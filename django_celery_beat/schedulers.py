"""Beat Scheduler Implementation."""
import logging
import math
from collections.abc import Mapping
from datetime import datetime, timedelta
from datetime import timezone as datetime_timezone
from multiprocessing.util import Finalize
from time import monotonic

try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except ImportError:
    from backports.zoneinfo import ZoneInfo  # Python 3.8

from celery import current_app, schedules
from celery.beat import ScheduleEntry, Scheduler
from celery.utils.log import get_logger
from celery.utils.time import maybe_make_aware
from django.conf import settings
from django.core.exceptions import ObjectDoesNotExist
from django.db import close_old_connections, transaction
from django.db.models import Exists, OuterRef, Q
from django.db.utils import DatabaseError, InterfaceError
from django.utils import timezone
from kombu.utils.encoding import safe_repr, safe_str
from kombu.utils.json import dumps, loads

from .clockedschedule import clocked
from .models import (ClockedSchedule, CrontabSchedule, IntervalSchedule,
                     PeriodicTask, PeriodicTasks, SolarSchedule)
from .utils import NEVER_CHECK_TIMEOUT, aware_now, ensure_aware, now

# This scheduler must wake up more frequently than the
# regular of 5 minutes because it needs to take external
# changes to the schedule into account.
DEFAULT_MAX_INTERVAL = 5  # seconds
SCHEDULE_SYNC_MAX_INTERVAL = 300  # 5 minutes
DEFAULT_SCHEDULE_CHECK_INTERVAL = 1  # seconds

ADD_ENTRY_ERROR = """\
Cannot add entry %r to database schedule: %r. Contents: %r
"""
LOAD_ENTRY_ERROR = """\
Cannot load periodic task %r from the database, it will not run: %r
"""

logger = get_logger(__name__)
debug, info, warning = logger.debug, logger.info, logger.warning


class ModelEntry(ScheduleEntry):
    """Scheduler entry taken from database row."""

    model_schedules = (
        (schedules.crontab, CrontabSchedule, 'crontab'),
        (schedules.schedule, IntervalSchedule, 'interval'),
        (schedules.solar, SolarSchedule, 'solar'),
        (clocked, ClockedSchedule, 'clocked')
    )
    save_fields = ['last_run_at', 'total_run_count', 'no_changes']

    def __init__(self, model, app=None):
        """Initialize the model entry."""
        self.app = app or current_app._get_current_object()
        self.name = model.name
        self.task = model.task
        try:
            self.schedule = model.schedule
        except model.DoesNotExist:
            logger.error(
                'Disabling schedule %s that was removed from database',
                self.name,
            )
            self._disable(model)
        try:
            self.args = loads(model.args or '[]')
            self.kwargs = loads(model.kwargs or '{}')
        except ValueError as exc:
            logger.exception(
                'Removing schedule %s for argument deseralization error: %r',
                self.name, exc,
            )
            self._disable(model)

        # Send options from CELERY_BEAT_SCHEDULE that have no database
        # column (e.g. MessageGroupId for SQS FIFO queues) are not stored;
        # take them from the configuration (celery/django-celery-beat#954).
        # Values stored in the database columns below take precedence.
        self.options = self._beat_schedule_options(model)
        for option in ['queue', 'exchange', 'routing_key', 'priority']:
            value = getattr(model, option)
            if value is None:
                continue
            self.options[option] = value

        if getattr(model, 'expires_', None):
            self.options['expires'] = getattr(model, 'expires_')

        headers = loads(model.headers or '{}')
        headers['periodic_task_name'] = model.name
        self.options['headers'] = headers

        self.total_run_count = model.total_run_count
        self.model = model

        if not model.last_run_at:
            model.last_run_at = model.date_changed or self._default_now()
            # When USE_TZ is False, Django's auto_now writes date_changed as a
            # naive datetime in settings.TIME_ZONE (local time). is_due() feeds
            # last_run_at to maybe_make_aware, which assumes naive == UTC, so
            # date_changed must be normalized to naive UTC to avoid a timezone-
            # offset shift. aware values (USE_TZ=True) are left as-is.
            # The normalized value is persisted on save() and thus coexists
            # with date_changed (naive local time) in the DB under different
            # timezone semantics; this is unavoidable for naive datetimes.
            if (
                model.date_changed
                and not getattr(settings, 'USE_TZ', False)
                and timezone.is_naive(model.last_run_at)
            ):
                model.last_run_at = timezone.make_aware(
                    model.last_run_at,
                    timezone.get_default_timezone(),
                ).astimezone(datetime_timezone.utc).replace(tzinfo=None)
            if self.model.start_time:
                schedule = getattr(self, 'schedule', None)
                if isinstance(schedule, (schedules.crontab, schedules.solar)):
                    # Calendar schedules: count from the later of start_time
                    # and the task's creation, so beat waits for the next
                    # matching slot instead of running at once because of
                    # a slot that passed before start_time or before the
                    # task existed (celery/django-celery-beat#912).
                    start_time = self._comparable_start_time(
                        model.start_time, model.last_run_at)
                    model.last_run_at = max(model.last_run_at, start_time)
                else:
                    # Intervals: put last_run_at way in the past so the
                    # task runs at start_time and does not block the heap.
                    model.last_run_at = model.last_run_at \
                        - timedelta(days=365 * 30)

        self.last_run_at = model.last_run_at

    @staticmethod
    def _comparable_start_time(start_time, reference):
        """Return start_time in the same naive/aware form as reference."""
        if timezone.is_aware(reference):
            if timezone.is_naive(start_time):
                start_time = timezone.make_aware(
                    start_time, timezone.get_default_timezone())
            return start_time
        # Naive last_run_at is UTC (see the USE_TZ=False handling above).
        if timezone.is_naive(start_time):
            start_time = timezone.make_aware(
                start_time, timezone.get_default_timezone())
        return start_time.astimezone(datetime_timezone.utc).replace(
            tzinfo=None)

    def _disable(self, model):
        model.no_changes = True
        model.enabled = False
        model.save()

    def _disable_one_off(self, model):
        model.enabled = False
        model.total_run_count = 0  # Reset
        model.no_changes = False  # Mark the model entry as changed
        # Persist only the fields this method modifies; include last_run_at
        # because PeriodicTask.save() clears it when enabled=False (see #1069).
        model.save(update_fields=[
            'enabled', 'total_run_count', 'last_run_at', 'date_changed',
        ])

    def _disable_when_due(self, disable):
        """Disable the task, or retry soon if the database is unavailable.

        Called from ``is_due()``, where an exception would stop beat.
        """
        model = self.model
        state = {
            field: getattr(model, field)
            for field in ('enabled', *self.save_fields)
        }
        try:
            disable(model)
        except (DatabaseError, InterfaceError) as exc:
            logger.exception(
                'Cannot disable periodic task %r, will retry: %r',
                self.name, exc,
            )
            # Nothing was saved: undo the in-memory changes, so the next
            # check tries again and a one-off keeps its run count.
            for field, value in state.items():
                setattr(model, field, value)
            return schedules.schedstate(False, DEFAULT_MAX_INTERVAL)
        # Don't recheck
        return schedules.schedstate(False, NEVER_CHECK_TIMEOUT)

    def is_due(self):
        if not self.model.enabled:
            # 5 second delay for re-enable.
            return schedules.schedstate(False, 5.0)

        # START DATE: only run after the `start_time`, if one exists.
        if self.model.start_time is not None:
            # A naive _default_now() is UTC, a naive start_time is local time.
            now = maybe_make_aware(self._default_now())
            if now < ensure_aware(self.model.start_time):
                # The datetime is before the start date - don't run.
                # send a delay to retry on start_time
                current_tz = now.tzinfo
                start_time = self.model.due_start_time(current_tz)
                time_remaining = start_time - now
                delay = math.ceil(time_remaining.total_seconds())

                return schedules.schedstate(False, delay)

        # EXPIRED TASK: Disable task when expired
        if self.model.expires is not None:
            now = maybe_make_aware(self._default_now())
            if now >= ensure_aware(self.model.expires):
                return self._disable_when_due(self._disable)

        # ONE OFF TASK: Disable one off tasks after they've ran once
        if self.model.one_off and self.model.enabled \
                and self.model.total_run_count > 0:
            return self._disable_when_due(self._disable_one_off)

        # CAUTION: make_aware assumes settings.TIME_ZONE for naive datetimes,
        # while maybe_make_aware assumes utc for naive datetimes
        tz = self.app.timezone
        last_run_at_in_tz = maybe_make_aware(self.last_run_at).astimezone(tz)
        return self.schedule.is_due(last_run_at_in_tz)

    def _default_now(self):
        if getattr(settings, 'DJANGO_CELERY_BEAT_TZ_AWARE', True):
            now = datetime.now(self.app.timezone)
        else:
            # this ends up getting passed to maybe_make_aware, which expects
            # all naive datetime objects to be in utc time.
            now = datetime.utcnow()
        return now

    def __next__(self):
        self.model.last_run_at = self._default_now()
        self.model.total_run_count += 1
        self.model.no_changes = True
        return self.__class__(self.model, app=self.app)

    def save(self):
        # Object may not be synchronized, so only
        # change the fields we care about.
        obj = type(self.model)._default_manager.get(pk=self.model.pk)
        for field in self.save_fields:
            setattr(obj, field, getattr(self.model, field))
        if obj.last_run_at:
            # Naive last_run_at values are UTC (see is_due()). Django would
            # take them as TIME_ZONE when USE_TZ is True, and some databases
            # reject aware datetimes when it is False.
            last_run_at = maybe_make_aware(obj.last_run_at)
            if not getattr(settings, 'USE_TZ', False):
                last_run_at = last_run_at.astimezone(
                    datetime_timezone.utc).replace(tzinfo=None)
            obj.last_run_at = last_run_at
        # Write only those columns: a full save would insert the task again
        # if it was deleted after the get() above, and would overwrite
        # edits made in the meantime.
        columns = {field.name for field in obj._meta.concrete_fields}
        update_fields = columns.intersection(
            [*self.save_fields, 'date_changed'])
        using = obj._state.db
        try:
            with transaction.atomic(using=using):
                obj.save(update_fields=update_fields)
        except DatabaseError as exc:
            # Django raises DatabaseError when no row was updated.
            manager = type(obj)._default_manager.using(using)
            if manager.filter(pk=obj.pk).exists():
                raise
            raise type(obj).DoesNotExist(
                f'Periodic task {self.name!r} was deleted') from exc

    @classmethod
    def to_model_schedule(cls, schedule):
        for schedule_type, model_type, model_field in cls.model_schedules:
            schedule = schedules.maybe_schedule(schedule)
            if isinstance(schedule, schedule_type):
                model_schedule = model_type.from_schedule(schedule)
                model_schedule.save()
                return model_schedule, model_field
        raise ValueError(
            f'Cannot convert schedule type {schedule!r} to model')

    @classmethod
    def from_entry(cls, name, app=None, **entry):
        states = PeriodicTask.BeatSchedule
        defaults = cls._unpack_fields(**entry)
        defaults['beat_schedule_state'] = states.LISTED
        manager = PeriodicTask._default_manager
        if manager.filter(
            name=name, beat_schedule_state=states.REMOVED
        ).exists():
            # Beat disabled it when it left the settings, and it is back.
            defaults.setdefault('enabled', True)
        obj, created = manager.update_or_create(name=name, defaults=defaults)
        return cls(obj, app=app)

    @classmethod
    def _unpack_fields(cls, schedule,
                       args=None, kwargs=None, relative=None, options=None,
                       **entry):
        entry_schedules = {
            model_field: None for _, _, model_field in cls.model_schedules
        }
        model_schedule, model_field = cls.to_model_schedule(schedule)
        entry_schedules[model_field] = model_schedule
        entry.update(
            entry_schedules,
            args=dumps(args or []),
            kwargs=dumps(kwargs or {}),
            **cls._unpack_options(**options or {})
        )
        return entry

    @classmethod
    def _unpack_options(cls, queue=None, exchange=None, routing_key=None,
                        priority=None, headers=None, expire_seconds=None,
                        **kwargs):
        return {
            'queue': queue,
            'exchange': exchange,
            'routing_key': routing_key,
            'priority': priority,
            'headers': dumps(headers or {}),
            'expire_seconds': expire_seconds,
        }

    #: Entry options that are stored in PeriodicTask columns.
    column_options = frozenset((
        'queue', 'exchange', 'routing_key', 'priority', 'headers',
        'expire_seconds',
    ))

    def _beat_schedule_options(self, model):
        """Extra send options for ``model`` from ``beat_schedule``.

        Only used when the configuration has an entry with the same name
        and the same task, i.e. the task was installed from it.
        """
        beat_schedule = getattr(self.app.conf, 'beat_schedule', None)
        if not isinstance(beat_schedule, Mapping):
            return {}
        conf_entry = beat_schedule.get(model.name)
        if not isinstance(conf_entry, Mapping) \
                or conf_entry.get('task') != model.task:
            return {}
        options = conf_entry.get('options')
        if not isinstance(options, Mapping):
            return {}
        return {key: value for key, value in options.items()
                if key not in self.column_options}

    def __repr__(self):
        return '<ModelEntry: {} {}(*{}, **{}) {}>'.format(
            safe_str(self.name), self.task, safe_repr(self.args),
            safe_repr(self.kwargs), self.schedule,
        )


class DatabaseScheduler(Scheduler):
    """Database-backed Beat Scheduler."""

    Entry = ModelEntry
    Model = PeriodicTask
    Changes = PeriodicTasks

    _schedule = None
    _last_timestamp = None
    _no_marker_yet = False
    _initial_read = True
    _heap_invalidated = False
    _last_full_sync = None
    _last_change_check = None

    def __init__(self, *args, **kwargs):
        """Initialize the database scheduler."""
        self._dirty = set()
        Scheduler.__init__(self, *args, **kwargs)
        self._finalize = Finalize(self, self.sync, exitpriority=5)
        self.max_interval = (
            kwargs.get('max_interval')
            or self.app.conf.beat_max_loop_interval
            or DEFAULT_MAX_INTERVAL)

    def setup_schedule(self):
        self.install_default_entries(self.schedule)
        self.update_from_dict(self.app.conf.beat_schedule)
        if getattr(
            settings, 'DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS', False
        ):
            self.disable_removed_tasks()

    def disable_removed_tasks(self):
        """Disable tasks that are no longer in ``CELERY_BEAT_SCHEDULE``.

        Only tasks that beat copied from the settings are touched, never the
        ones created in the admin or in code.
        """
        states = self.Model.BeatSchedule
        listed = set(self.app.conf.beat_schedule or ())
        if self.app.conf.result_expires:
            listed.add('celery.backend_cleanup')
        removed = [
            task for task in self.Model._default_manager.filter(
                enabled=True, beat_schedule_state=states.LISTED)
            if task.name not in listed
        ]
        for task in removed:
            info('DatabaseScheduler: disabling %r, it was removed from '
                 'CELERY_BEAT_SCHEDULE', task.name)
            task.enabled = False
            task.beat_schedule_state = states.REMOVED
            task.save(update_fields=[
                'enabled', 'beat_schedule_state', 'last_run_at',
                'date_changed',
            ])
            self.schedule.pop(task.name, None)

    def all_as_schedule(self):
        debug('DatabaseScheduler: Fetching database schedule')
        s = {}
        for model in self.enabled_models():
            try:
                s[model.name] = self.Entry(model, app=self.app)
            except (ValueError, schedules.ParseException) as exc:
                logger.exception(LOAD_ENTRY_ERROR, model.name, exc)
        return s

    def enabled_models(self):
        """Return list of enabled periodic tasks.

        Allows overriding how the list of periodic tasks is fetched without
        duplicating the filtering/querying logic.
        """
        return list(self.enabled_models_qs())

    def enabled_models_qs(self):
        next_schedule_sync = now() + timedelta(
            seconds=SCHEDULE_SYNC_MAX_INTERVAL
        )
        # Keep this as an anti-join: it avoids both the nullable outer join and
        # the OR-correlated subquery produced by the equivalent positive form.
        future_clocked_tasks = ClockedSchedule.objects.filter(
            pk=OuterRef('clocked_id'),
            clocked_time__gt=next_schedule_sync,
        )

        exclude_cron_tasks_query = self._get_crontab_exclude_query()

        # Fetch only the tasks we need to consider
        return (
            self.Model.objects.enabled()
            .filter(~Exists(future_clocked_tasks))
            .exclude(exclude_cron_tasks_query)
        )

    def _get_crontab_exclude_query(self):
        """
        Build a query to exclude crontab tasks based on their hour value,
        adjusted for timezone differences relative to the server.

        The server-hour window is computed in Python for every timezone in
        use, and crontabs are then matched on their textual ``hour`` value.
        This keeps the generated SQL free of casts and arithmetic, which
        broke on Oracle (ORA-01722 when casting ``'*'``, #1054) and on
        MySQL drivers that mishandle the ``%`` operator (#922).
        """
        # Get server time based on Django settings
        server_time = aware_now()
        server_hour = server_time.hour

        # Window of +/- 2 hours around the current hour in server tz.
        hours_to_include = {
            (server_hour + offset) % 24 for offset in range(-2, 3)
        }
        hours_to_include.add(4)  # celery's default cleanup task

        excluded_crontabs = Q(pk__in=[])
        for timezone_name in self._get_unique_timezone_names():
            tz_offset = self._get_timezone_offset(timezone_name)
            excluded_hours = [
                hour for hour in range(24)
                if (hour + tz_offset) % 24 not in hours_to_include
            ]
            if excluded_hours:
                excluded_crontabs |= Q(
                    timezone=timezone_name,
                    hour__in=self._hour_values(excluded_hours),
                )

        excluded_hour_task_ids = CrontabSchedule.objects.filter(
            excluded_crontabs
        ).values_list('id', flat=True)

        # Build the final exclude query:
        # Exclude crontab tasks that are not in our include list
        exclude_query = Q(crontab__isnull=False) & Q(
            crontab__id__in=excluded_hour_task_ids
        )

        return exclude_query

    @staticmethod
    def _hour_values(hours):
        """Textual forms of the given hours: ``"7"`` and ``"07"``."""
        values = []
        for hour in hours:
            values.append(str(hour))
            if hour < 10:
                values.append(f"{hour:02d}")
        return values

    def _get_valid_hour_formats(self):
        """
        Return a list of all valid hour values (0-23).
        Both zero-padded ("00"–"09") and non-padded ("0"–"23")
        """
        return [str(hour) for hour in range(24)] + [
            f"{hour:02d}" for hour in range(10)
        ]

    def _get_unique_timezone_names(self):
        """Get a list of all unique timezone names used in CrontabSchedule"""
        # Clear the model's default ordering: otherwise the ordering columns
        # are added to SELECT DISTINCT and timezones are repeated (#947).
        return CrontabSchedule.objects.order_by().values_list(
            'timezone', flat=True
        ).distinct()

    def _get_timezone_offset(self, timezone_name):
        """
        Args:
            timezone_name: The name of the timezone or a ZoneInfo object

        Returns:
            int: The hour offset
        """
        # Get server timezone
        server_time = aware_now()
        # Use server_time.tzinfo directly if it is already a ZoneInfo instance
        if isinstance(server_time.tzinfo, ZoneInfo):
            server_tz = server_time.tzinfo
        else:
            server_tz = ZoneInfo(str(server_time.tzinfo))

        if isinstance(timezone_name, ZoneInfo):
            timezone_name = timezone_name.key

        target_tz = ZoneInfo(timezone_name)

        # Use a fixed point in time for the calculation to avoid DST issues
        fixed_dt = datetime(2023, 1, 1, 12, 0, 0)

        # Calculate the offset
        dt1 = fixed_dt.replace(tzinfo=server_tz)
        dt2 = fixed_dt.replace(tzinfo=target_tz)

        # Calculate hour difference
        offset_seconds = (
            dt1.utcoffset().total_seconds() - dt2.utcoffset().total_seconds()
        )
        offset_hours = int(offset_seconds / 3600)

        return offset_hours

    def _should_check_changes(self):
        """Whether it is time to ask the database for changes again.

        ``schedule`` is read at least once per tick, and beat ticks once per
        task it sends, so without a limit a busy beat runs one query per
        task (celery/django-celery-beat#909).
        """
        interval = getattr(
            settings, 'DJANGO_CELERY_BEAT_SCHEDULE_CHECK_INTERVAL',
            DEFAULT_SCHEDULE_CHECK_INTERVAL)
        current = monotonic()
        if (
            interval and self._last_change_check is not None
            and current - self._last_change_check < interval
        ):
            return False
        self._last_change_check = current
        return True

    def schedule_changed(self):
        try:
            close_old_connections()

            # If MySQL is running with transaction isolation level
            # REPEATABLE-READ (default), then we won't see changes done by
            # other transactions until the current transaction is
            # committed (Issue #41).
            try:
                transaction.commit()
            except transaction.TransactionManagementError:
                pass  # not in transaction management.

            last, ts = self._last_timestamp, self.Changes.last_change()
        except DatabaseError as exc:
            logger.exception('Database gave error: %r', exc)
            return False
        except InterfaceError:
            warning(
                'DatabaseScheduler: InterfaceError in schedule_changed(), '
                'waiting to retry in next call...'
            )
            return False

        try:
            if ts and self._no_marker_yet:
                # First change ever: there is no older timestamp to compare
                # with, because the PeriodicTasks row did not exist when
                # the tasks were read.
                self._no_marker_yet = False
                return True
            if ts and ts > (last or ts):
                return True
        finally:
            self._last_timestamp = ts
        return False

    def reserve(self, entry):
        new_entry = next(entry)
        # Need to store entry by name, because the entry may change
        # in the mean time.
        self._dirty.add(new_entry.name)
        return new_entry

    def apply_async(self, entry, producer=None, advance=True, **kwargs):
        result = super().apply_async(
            entry, producer=producer, advance=advance, **kwargs)
        # Save a one-off as soon as it was sent. Otherwise the run is only
        # known in memory until the next sync(), and a beat that is killed
        # before that sends the task again when it restarts.
        model = getattr(entry, 'model', None)
        if getattr(model, 'one_off', False) and entry.name in self._dirty:
            self._save_sent_one_off(entry)
        return result

    def _save_sent_one_off(self, entry):
        try:
            close_old_connections()
            entry.save()
        except (DatabaseError, InterfaceError, ObjectDoesNotExist) as exc:
            # Still dirty: sync() tries again.
            warning('Cannot save one-off task %r yet: %r', entry.name, exc)
        else:
            self._dirty.discard(entry.name)

    def sync(self):
        if logger.isEnabledFor(logging.DEBUG):
            debug('Writing entries...')
        success = set()
        try:
            close_old_connections()
            for name in self._dirty:
                try:
                    self._schedule[name].save()
                    success.add(name)
                except (KeyError, TypeError, ObjectDoesNotExist) as exc:
                    debug('Skipping dirty entry %r in sync(): %r', name, exc)
        except DatabaseError as exc:
            logger.exception('Database error while sync: %r', exc)
        except InterfaceError:
            warning(
                'DatabaseScheduler: InterfaceError in sync(), '
                'waiting to retry in next call...'
            )
        finally:
            self._dirty -= success

    def update_from_dict(self, mapping):
        s = {}
        for name, entry_fields in mapping.items():
            try:
                entry = self.Entry.from_entry(name,
                                              app=self.app,
                                              **entry_fields)
                if entry.model.enabled:
                    s[name] = entry

            except Exception as exc:
                logger.exception(ADD_ENTRY_ERROR, name, exc, entry_fields)
        self.schedule.update(s)

    def install_default_entries(self, data):
        entries = {}
        if self.app.conf.result_expires:
            entries.setdefault(
                'celery.backend_cleanup', {
                    'task': 'celery.backend_cleanup',
                    'schedule': schedules.crontab('0', '4', '*'),
                    'options': {'expire_seconds': 12 * 3600},
                },
            )
        self.update_from_dict(entries)

    def schedules_equal(self, *args, **kwargs):
        if self._heap_invalidated:
            self._heap_invalidated = False
            return False
        return super().schedules_equal(*args, **kwargs)

    def _refresh_schedule(self):
        fresh = self.all_as_schedule()
        if not self._schedule:
            return fresh
        # Dirty entries aren't saved yet,
        # keep their in-memory run metadata
        for name in self._dirty:
            if name not in fresh or name not in self._schedule:
                continue
            old, new = self._schedule[name], fresh[name]
            new.last_run_at = new.model.last_run_at = old.model.last_run_at
            new.total_run_count = new.model.total_run_count = old.model.total_run_count
            new.model.no_changes = old.model.no_changes
        return fresh

    @property
    def schedule(self):
        initial = update = False
        current_time = datetime.now()
        last_timestamp = self._last_timestamp
        no_marker_yet = self._no_marker_yet
        last_full_sync = self._last_full_sync

        if self._initial_read:
            debug('DatabaseScheduler: initial read')
            initial = update = True
            self._initial_read = False
            self._no_marker_yet = self.Changes.last_change() is None
            self._last_full_sync = current_time
        elif self._should_check_changes() and self.schedule_changed():
            info('DatabaseScheduler: Schedule changed.')
            update = True
            self._last_full_sync = current_time

        # Force update the schedule if it's been more than 5 minutes
        if not update:
            time_since_last_sync = (
                current_time - self._last_full_sync
            ).total_seconds()
            if (
                time_since_last_sync >= SCHEDULE_SYNC_MAX_INTERVAL
            ):
                debug(
                    'DatabaseScheduler: Forcing full sync after 5 minutes'
                )
                update = True
                self._last_full_sync = current_time

        if update:
            self.sync()
            try:
                self._schedule = self._refresh_schedule()
            except (DatabaseError, InterfaceError) as exc:
                if initial:
                    raise  # no schedule to fall back to
                logger.exception(
                    'DatabaseScheduler: cannot reload the schedule, keeping '
                    'the current one and retrying: %r', exc,
                )
                # Forget this attempt, so the next check reloads again.
                self._last_timestamp = last_timestamp
                self._no_marker_yet = no_marker_yet
                self._last_full_sync = last_full_sync
                return self._schedule
            # the schedule changed, invalidate the heap in Scheduler.tick
            if not initial:
                self._heap = []
                self._heap_invalidated = True
            if logger.isEnabledFor(logging.DEBUG):
                debug('Current schedule:\n%s', '\n'.join(
                    repr(entry) for entry in self._schedule.values()),
                )
        return self._schedule
