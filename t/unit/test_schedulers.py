import logging
import math
import os
import time
from datetime import datetime, timedelta
from datetime import timezone as dt_timezone
from itertools import count
from time import monotonic
from unittest.mock import patch

try:
    from zoneinfo import ZoneInfo  # Python 3.9+
except ImportError:
    from backports.zoneinfo import ZoneInfo  # Python 3.8

from unittest.mock import MagicMock

import pytest
from celery.schedules import crontab, schedule, solar
from celery.utils.time import maybe_make_aware
from django.contrib.admin.sites import AdminSite
from django.contrib.messages.storage.fallback import FallbackStorage
from django.core.exceptions import ObjectDoesNotExist
from django.db.utils import DatabaseError, InterfaceError, OperationalError
from django.test import RequestFactory, override_settings
from django.utils import timezone

from django_celery_beat import schedulers
from django_celery_beat.admin import PeriodicTaskAdmin
from django_celery_beat.clockedschedule import clocked
from django_celery_beat.models import (DAYS, ClockedSchedule, CrontabSchedule,
                                       IntervalSchedule, PeriodicTask,
                                       PeriodicTasks, SolarSchedule)
from django_celery_beat.tzcrontab import TzAwareCrontab
from django_celery_beat.utils import NEVER_CHECK_TIMEOUT, make_aware

_ids = count(0)


@pytest.fixture(autouse=True)
def no_multiprocessing_finalizers(patching):
    patching('multiprocessing.util.Finalize')
    patching('django_celery_beat.schedulers.Finalize')


class EntryTrackSave(schedulers.ModelEntry):

    def __init__(self, *args, **kwargs):
        self.saved = 0
        super().__init__(*args, **kwargs)

    def save(self):
        self.saved += 1
        super().save()


class EntrySaveRaises(schedulers.ModelEntry):

    def save(self):
        raise RuntimeError('this is expected')


class TrackingScheduler(schedulers.DatabaseScheduler):
    Entry = EntryTrackSave

    def __init__(self, *args, **kwargs):
        self.flushed = 0
        schedulers.DatabaseScheduler.__init__(self, *args, **kwargs)

    def sync(self):
        self.flushed += 1
        schedulers.DatabaseScheduler.sync(self)


@pytest.mark.django_db
class SchedulerCase:

    def create_model_interval(self, schedule, **kwargs):
        interval = IntervalSchedule.from_schedule(schedule)
        interval.save()
        return self.create_model(interval=interval, **kwargs)

    def create_model_crontab(self, schedule, **kwargs):
        crontab = CrontabSchedule.from_schedule(schedule)
        crontab.save()
        return self.create_model(crontab=crontab, **kwargs)

    def create_model_solar(self, schedule, **kwargs):
        solar = SolarSchedule.from_schedule(schedule)
        solar.save()
        return self.create_model(solar=solar, **kwargs)

    def create_model_clocked(self, schedule, **kwargs):
        clocked = ClockedSchedule.from_schedule(schedule)
        clocked.save()
        return self.create_model(clocked=clocked, one_off=True, **kwargs)

    def create_conf_entry(self):
        name = f'thefoo{next(_ids)}'
        return name, dict(
            task=f'djcelery.unittest.add{next(_ids)}',
            schedule=timedelta(0, 600),
            args=(),
            relative=False,
            kwargs={},
            options={'queue': 'extra_queue'}
        )

    def create_model(self, Model=PeriodicTask, **kwargs):
        entry = dict(
            name=f'thefoo{next(_ids)}',
            task=f'djcelery.unittest.add{next(_ids)}',
            args='[2, 2]',
            kwargs='{"callback": "foo"}',
            queue='xaz',
            routing_key='cpu',
            priority=1,
            headers='{"_schema_name": "foobar"}',
            exchange='foo',
        )
        return Model(**dict(entry, **kwargs))

    def create_interval_schedule(self):
        return IntervalSchedule.objects.create(every=10, period=DAYS)

    def create_crontab_schedule(self):
        return CrontabSchedule.objects.create()


@pytest.mark.django_db
class test_TzAwareCrontab_beat_cron_starting_deadline(SchedulerCase):
    """Tests for TzAwareCrontab with beat_cron_starting_deadline."""

    @override_settings(DJANGO_CELERY_BEAT_TZ_AWARE=True)
    @patch("django_celery_beat.tzcrontab.datetime")
    def test_due_when_within_starting_deadline(self, mock_datetime):
        """
        Test that a task is due if last_run_at is within
        beat_cron_starting_deadline.
        """
        # Create a mock app with 5 minute beat_cron_starting_deadline
        app = MagicMock()
        app.conf.beat_cron_starting_deadline = 300  # 5 minutes in seconds

        # Set current time to 12:05:50
        mock_now_utc = datetime(
            2023, 10, 26, 12, 5, 50, tzinfo=dt_timezone.utc
        )
        mock_datetime.now.return_value = mock_now_utc

        # Create a schedule that runs every 5 minutes (12:00, 12:05, etc.)
        schedule = TzAwareCrontab(app=app, tz=dt_timezone.utc, minute="*/5")

        # Last run was 290 seconds ago (12:01:00) - within the deadline window
        last_run_at_utc = mock_now_utc - timedelta(seconds=290)

        # Next scheduled run should be 12:05:00, but current time is 12:05:50
        # So the task is due, and the deadline check doesn't prevent execution
        due_status, next_check_delta = schedule.is_due(last_run_at_utc)
        assert due_status is True

    @override_settings(DJANGO_CELERY_BEAT_TZ_AWARE=True)
    @patch("django_celery_beat.tzcrontab.datetime")
    def test_not_due_when_outside_starting_deadline(self, mock_datetime):
        """
        Test that a task is NOT due if last_run_at is outside (older than)
        beat_cron_starting_deadline.
        """
        # Create a mock app with 2 minute beat_cron_starting_deadline
        app = MagicMock()
        app.conf.beat_cron_starting_deadline = 120  # 2 minutes in seconds

        # Set current time to 12:09:50
        mock_now_utc = datetime(
            2023, 10, 26, 12, 9, 50, tzinfo=dt_timezone.utc
        )
        mock_datetime.now.return_value = mock_now_utc

        # Create a schedule that runs every 5 minutes (12:00, 12:05, etc.)
        schedule_utc = TzAwareCrontab(
            app=app, tz=dt_timezone.utc, minute="*/5"
        )

        # Last run was 310 seconds ago (12:04:40) - outside the deadline window
        last_run_at_utc = mock_now_utc - timedelta(seconds=310)

        # Next scheduled run after 12:04:40 would be 12:05:00
        # This is in the past relative to current time, so normally due
        # BUT since last_run_at is before the deadline window, it's NOT due
        due_status, next_check_delta = schedule_utc.is_due(last_run_at_utc)
        assert due_status is False

    @override_settings(DJANGO_CELERY_BEAT_TZ_AWARE=True)
    @patch("django_celery_beat.tzcrontab.datetime")
    def test_not_due_with_recent_run(self, mock_datetime):
        """
        Test that a task is not due if last_run_at is recent,
        even with a starting_deadline set.
        """
        # Create a mock app with 5 minute beat_cron_starting_deadline
        app = MagicMock()
        app.conf.beat_cron_starting_deadline = 300  # 5 minutes in seconds

        # Create a schedule that runs every 5 minutes (12:00, 12:05, etc.)
        schedule = TzAwareCrontab(app=app, tz=dt_timezone.utc, minute="*/5")

        # Set current time to 12:04:30 (before next scheduled execution)
        mock_now_utc_early = datetime(
            2023, 10, 26, 12, 4, 30, tzinfo=dt_timezone.utc
        )
        mock_datetime.now.return_value = mock_now_utc_early

        # Last run was at 12:04:00
        # The next schedule would be at 12:05:00, which is in the future
        last_run_at_recent = datetime(
            2023, 10, 26, 12, 4, 0, tzinfo=dt_timezone.utc
        )

        # Calculate if the task is due
        # Since the next execution time is in the future, the task is not due
        # The deadline check doesn't matter for tasks not yet scheduled to run
        due_status, next_check_delta = schedule.is_due(last_run_at_recent)
        assert due_status is False

    @override_settings(DJANGO_CELERY_BEAT_TZ_AWARE=True)
    @patch("django_celery_beat.tzcrontab.datetime")
    def test_due_with_no_starting_deadline_set(self, mock_datetime):
        """
        Test that a task is due if last_run_at is old and no deadline is set.
        """
        # Create a mock app with no beat_cron_starting_deadline
        app = MagicMock()
        app.conf.beat_cron_starting_deadline = None

        # Set current time to 12:10:00
        mock_now_utc = datetime(
            2023, 10, 26, 12, 10, 0, tzinfo=dt_timezone.utc
        )
        mock_datetime.now.return_value = mock_now_utc

        # Create a schedule that runs every 5 minutes (12:00, 12:05, etc.)
        schedule_utc = TzAwareCrontab(
            app=app, tz=dt_timezone.utc, minute="*/5"
        )

        # Last run was 310 seconds ago (12:04:50)
        # With no deadline, age of the last run doesn't matter
        last_run_at_utc = mock_now_utc - timedelta(seconds=310)

        # Next scheduled time after 12:04:50 would be 12:05:00
        # Current time is 12:10:00, so this is in the past
        # With no deadline check, the task is due to run
        due_status, next_check_delta = schedule_utc.is_due(
            last_run_at_utc
        )
        assert due_status is True

    @override_settings(DJANGO_CELERY_BEAT_TZ_AWARE=True)
    @patch("django_celery_beat.tzcrontab.datetime")
    def test_due_with_starting_deadline_non_utc_timezone(self, mock_datetime):
        """
        Test with a non-UTC timezone for the schedule.
        """
        # Create a mock app with 5 minute beat_cron_starting_deadline
        app = MagicMock()
        app.conf.beat_cron_starting_deadline = 300  # 5 minutes in seconds
        app.timezone = ZoneInfo("America/New_York")

        # Use New York timezone for the schedule
        schedule_tz = ZoneInfo("America/New_York")

        # Set current time to 08:05:00 New York time
        mock_now_ny = datetime(2023, 10, 26, 8, 5, 0, tzinfo=schedule_tz)
        mock_datetime.now.return_value = mock_now_ny

        # Create a schedule that runs every 5 minutes in NY time
        schedule_ny = TzAwareCrontab(app=app, tz=schedule_tz, minute="*/5")

        # Last run was 290 seconds ago - within deadline window
        # The deadline window starts at 08:00:00 (current time - 5 minutes)
        # Since 08:00:10 is after 08:00:00, it's within the deadline window
        last_run_at_ny = mock_now_ny - timedelta(seconds=290)

        # Next scheduled time after 08:00:10 would be 08:05:00
        # Current time is 08:05:00, so this is due
        # The deadline check doesn't prevent execution
        due_status, next_check_delta = schedule_ny.is_due(last_run_at_ny)
        assert due_status is True


@pytest.mark.django_db
class test_ModelEntry(SchedulerCase):
    Entry = EntryTrackSave

    def test_entry(self):
        m = self.create_model_interval(schedule(timedelta(seconds=10)))
        e = self.Entry(m, app=self.app)

        assert e.args == [2, 2]
        assert e.kwargs == {'callback': 'foo'}
        assert e.schedule
        assert e.total_run_count == 0
        assert isinstance(e.last_run_at, datetime)
        assert e.options['queue'] == 'xaz'
        assert e.options['exchange'] == 'foo'
        assert e.options['routing_key'] == 'cpu'
        assert e.options['priority'] == 1
        assert e.options['headers']['_schema_name'] == 'foobar'
        assert e.options['headers']['periodic_task_name'] == m.name

        right_now = self.app.now()
        m2 = self.create_model_interval(
            schedule(timedelta(seconds=10)),
            last_run_at=right_now,
        )

        assert m2.last_run_at
        e2 = self.Entry(m2, app=self.app)
        assert e2.last_run_at is right_now

        e3 = next(e2)
        assert e3.last_run_at > e2.last_run_at
        assert e3.total_run_count == 1

    def test_next_keeps_app(self):
        other = self.Celery('other', set_as_current=False)
        other.conf.timezone = 'Australia/Melbourne'
        m = self.create_model_interval(schedule(timedelta(seconds=10)))

        e = next(next(self.Entry(m, app=other)))

        assert e.app is other
        assert e.last_run_at.tzinfo == other.timezone

    @override_settings(
        USE_TZ=False,
        DJANGO_CELERY_BEAT_TZ_AWARE=False
    )
    @pytest.mark.usefixtures('depends_on_current_app')
    @timezone.override('Europe/Berlin')
    @pytest.mark.celery(timezone='Europe/Berlin')
    def test_entry_is_due__no_use_tz(self):
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "Europe/Berlin"
        if hasattr(time, "tzset"):
            time.tzset()
        assert self.app.timezone.key == 'Europe/Berlin'

        # simulate last_run_at from DB - not TZ aware but localtime
        right_now = datetime.utcnow()

        m = self.create_model_crontab(
            crontab(minute='*/10'),
            last_run_at=right_now,
        )
        e = self.Entry(m, app=self.app)

        assert e.is_due().is_due is False
        assert e.is_due().next <= 600  # 10 minutes; see above
        if old_tz is not None:
            os.environ["TZ"] = old_tz
        else:
            del os.environ["TZ"]
        if hasattr(time, "tzset"):
            time.tzset()

    @override_settings(
        USE_TZ=False,
        DJANGO_CELERY_BEAT_TZ_AWARE=False
    )
    @pytest.mark.usefixtures('depends_on_current_app')
    @timezone.override('Europe/Berlin')
    @pytest.mark.celery(timezone='Europe/Berlin')
    def test_entry_and_model_last_run_at_with_utc_no_use_tz(self, monkeypatch):
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "Europe/Berlin"
        if hasattr(time, "tzset"):
            time.tzset()
        assert self.app.timezone.key == 'Europe/Berlin'
        # simulate last_run_at from DB - not TZ aware but localtime
        right_now = datetime.utcnow()
        # make sure to use fixed date time
        monkeypatch.setattr(self.Entry, '_default_now', lambda o: right_now)
        m = self.create_model_crontab(
            crontab(minute='*/10')
        )
        m.save()
        e = self.Entry(m, app=self.app)
        e.save()
        m.refresh_from_db()

        assert m.last_run_at == e.last_run_at

        if old_tz is not None:
            os.environ["TZ"] = old_tz
        else:
            del os.environ["TZ"]
        if hasattr(time, "tzset"):
            time.tzset()

    @override_settings(
        USE_TZ=False,
        DJANGO_CELERY_BEAT_TZ_AWARE=False
    )
    @pytest.mark.usefixtures('depends_on_current_app')
    @timezone.override('Europe/Berlin')
    @pytest.mark.celery(timezone='Europe/Berlin')
    def test_entry_and_model_last_run_at_when_model_changed(self, monkeypatch):
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "Europe/Berlin"
        if hasattr(time, "tzset"):
            time.tzset()
        assert self.app.timezone.key == 'Europe/Berlin'
        # simulate last_run_at from DB - not TZ aware but localtime
        right_now = datetime.utcnow()
        # make sure to use fixed date time
        monkeypatch.setattr(self.Entry, '_default_now', lambda o: right_now)
        m = self.create_model_crontab(
            crontab(minute='*/10')
        )
        m.save()
        e = self.Entry(m, app=self.app)
        e.save()
        m.refresh_from_db()

        # The just created model has no value for date_changed
        # so last_run_at should be set to the Entry._default_now()
        assert m.last_run_at == e.last_run_at

        # If the model has been updated and the entry.last_run_at is None,
        # entry.last_run_at should be set to the value of model.date_changed.
        # see #717
        m2 = self.create_model_crontab(
            crontab(minute='*/10')
        )
        m2.save()
        m2.refresh_from_db()
        assert m2.date_changed is not None
        e2 = self.Entry(m2, app=self.app)
        e2.save()
        assert m2.last_run_at == m2.date_changed

        if old_tz is not None:
            os.environ["TZ"] = old_tz
        else:
            del os.environ["TZ"]
        if hasattr(time, "tzset"):
            time.tzset()

    @override_settings(
        USE_TZ=False,
        DJANGO_CELERY_BEAT_TZ_AWARE=False,
        TIME_ZONE="Europe/Berlin",
        CELERY_TIMEZONE="America/New_York"
    )
    @pytest.mark.usefixtures('depends_on_current_app')
    @timezone.override('Europe/Berlin')
    @pytest.mark.celery(timezone='America/New_York')
    def test_entry_is_due__celery_timezone_doesnt_match_time_zone(self):
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "Europe/Berlin"
        if hasattr(time, "tzset"):
            time.tzset()
        assert self.app.timezone.key == 'America/New_York'

        # simulate last_run_at all none, doing the same thing that
        # _default_now() would do
        right_now = datetime.utcnow()

        m = self.create_model_crontab(
            crontab(minute='*/10'),
            last_run_at=right_now,
        )
        e = self.Entry(m, app=self.app)

        assert e.is_due().is_due is False
        assert e.is_due().next <= 600  # 10 minutes; see above
        if old_tz is not None:
            os.environ["TZ"] = old_tz
        else:
            del os.environ["TZ"]
        if hasattr(time, "tzset"):
            time.tzset()

    @override_settings(
        USE_TZ=False,
        DJANGO_CELERY_BEAT_TZ_AWARE=False,
        TIME_ZONE='Europe/Berlin',
    )
    @pytest.mark.usefixtures('depends_on_current_app')
    @timezone.override('Europe/Berlin')
    @pytest.mark.celery(timezone='Europe/Berlin')
    def test_entry_is_due_after_edit_uses_date_changed_no_use_tz(self):
        # Editing a task clears last_run_at (see PeriodicTask.save), so on
        # reload the entry falls back to model.date_changed. Under USE_TZ=False
        # and a non-UTC TIME_ZONE, date_changed is a naive *local* datetime
        # (Django auto_now), while _default_now() returns naive UTC. is_due()'s
        # maybe_make_aware assumes naive == UTC, so date_changed must be
        # normalized to naive UTC first; otherwise last_run_at lands hours in
        # the future and the task stops firing after a manual edit.
        old_tz = os.environ.get("TZ")
        os.environ["TZ"] = "Europe/Berlin"
        if hasattr(time, "tzset"):
            time.tzset()
        try:
            assert self.app.timezone.key == 'Europe/Berlin'

            m = self.create_model_crontab(crontab(minute='*/10'))
            m.save()
            m.refresh_from_db()
            assert m.date_changed is not None

            # Simulate the post-edit reload: last_run_at cleared, so the entry
            # reconstructs it from date_changed (a naive Berlin datetime here).
            m.last_run_at = None
            e = self.Entry(m, app=self.app)

            # date_changed is Berlin local; normalized last_run_at must be the
            # UTC equivalent (1 or 2 hours earlier, depending on DST), not the
            # local value. Assert the exact UTC equivalent so the check holds
            # regardless of the season in which the test runs.
            expected_utc = (
                timezone.make_aware(m.date_changed, timezone.get_default_timezone())
                .astimezone(dt_timezone.utc)
                .replace(tzinfo=None)
            )
            assert e.last_run_at == expected_utc

            # last_run_at must not be in the future: is_due reports the task is
            # due now or within the next 10-minute slot, not hours away.
            due = e.is_due()
            assert due.next <= 600  # 10 minutes
        finally:
            if old_tz is not None:
                os.environ["TZ"] = old_tz
            else:
                del os.environ["TZ"]
            if hasattr(time, "tzset"):
                time.tzset()

    def test_task_with_start_time(self):
        interval = 10
        right_now = self.app.now()
        one_interval_ago = right_now - timedelta(seconds=interval)
        m = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            start_time=right_now,
            last_run_at=one_interval_ago
        )
        e = self.Entry(m, app=self.app)
        isdue, delay = e.is_due()
        assert isdue
        assert delay == interval

        tomorrow = right_now + timedelta(days=1)
        m2 = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            start_time=tomorrow,
            last_run_at=one_interval_ago
        )
        e2 = self.Entry(m2, app=self.app)
        isdue, delay = e2.is_due()
        assert not isdue
        assert delay == math.ceil(
            (tomorrow - right_now).total_seconds()
        )

    def test_one_off_task(self):
        interval = 10
        right_now = self.app.now()
        one_interval_ago = right_now - timedelta(seconds=interval)
        m = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            one_off=True,
            last_run_at=one_interval_ago,
            total_run_count=0
        )
        e = self.Entry(m, app=self.app)
        isdue, delay = e.is_due()
        assert isdue
        assert delay == interval

        m2 = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            one_off=True,
            last_run_at=one_interval_ago,
            total_run_count=1
        )
        m2.save()  # persist: is_due() one-off branch updates the row via update_fields
        e2 = self.Entry(m2, app=self.app)
        isdue, delay = e2.is_due()
        assert not isdue
        assert delay == NEVER_CHECK_TIMEOUT

    def test_one_off_disable_uses_update_fields(self):
        """is_due() for a fired one-off must not full-save the cached instance.

        A full-field save silently overwrites concurrent database changes to
        the row (and can raise IntegrityError if a related record was
        deleted concurrently).
        """
        task = self.create_model_crontab(
            crontab(minute='*'),
            one_off=True,
            total_run_count=1,
        )
        task.save()
        entry = self.Entry(task, app=self.app)

        # Simulate a concurrent change made after the entry cached the model
        PeriodicTask.objects.filter(pk=task.pk).update(
            description='changed concurrently')

        entry.is_due()

        task.refresh_from_db()
        assert task.enabled is False
        assert task.total_run_count == 0
        assert task.last_run_at is None
        # The concurrent change must survive; a full-field save would have
        # clobbered it with the stale cached value.
        assert task.description == 'changed concurrently'

    @pytest.mark.parametrize('error', [OperationalError, InterfaceError])
    def test_expired_task_survives_database_error(self, error):
        m = self.create_model_interval(
            schedule(timedelta(seconds=10)),
            expires=self.app.now() - timedelta(seconds=1),
            last_run_at=self.app.now() - timedelta(minutes=1),
        )
        m.save()
        last_run_at = m.last_run_at
        e = self.Entry(m, app=self.app)

        with patch.object(PeriodicTask, 'save', side_effect=error('gone')):
            isdue, delay = e.is_due()

        # Not sent, and the model still says what the database says.
        assert not isdue
        assert delay == schedulers.DEFAULT_MAX_INTERVAL
        assert m.enabled is True
        assert m.last_run_at == last_run_at

        # The database is back: the next check disables it.
        isdue, delay = e.is_due()
        assert not isdue
        assert delay == NEVER_CHECK_TIMEOUT
        m.refresh_from_db()
        assert m.enabled is False

    @pytest.mark.parametrize('error', [OperationalError, InterfaceError])
    def test_finished_one_off_survives_database_error(self, error):
        m = self.create_model_interval(
            schedule(timedelta(seconds=10)),
            one_off=True,
            total_run_count=1,
            last_run_at=self.app.now() - timedelta(minutes=1),
        )
        m.save()
        e = self.Entry(m, app=self.app)

        with patch.object(PeriodicTask, 'save', side_effect=error('gone')):
            isdue, delay = e.is_due()

        # The run count must survive, otherwise the task would be sent again.
        assert not isdue
        assert delay == schedulers.DEFAULT_MAX_INTERVAL
        assert m.enabled is True
        assert m.total_run_count == 1

        isdue, delay = e.is_due()
        assert not isdue
        assert delay == NEVER_CHECK_TIMEOUT
        m.refresh_from_db()
        assert m.enabled is False

    def test_task_with_expires(self):
        interval = 10
        right_now = self.app.now()
        one_second_later = right_now + timedelta(seconds=1)
        m = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            start_time=right_now,
            expires=one_second_later
        )
        e = self.Entry(m, app=self.app)
        isdue, delay = e.is_due()
        assert isdue
        assert delay == interval

        m2 = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            start_time=right_now,
            expires=right_now
        )
        e2 = self.Entry(m2, app=self.app)
        isdue, delay = e2.is_due()
        assert not isdue
        assert delay == NEVER_CHECK_TIMEOUT

        one_second_ago = right_now - timedelta(seconds=1)
        m2 = self.create_model_interval(
            schedule(timedelta(seconds=interval)),
            start_time=right_now,
            expires=one_second_ago
        )
        e2 = self.Entry(m2, app=self.app)
        isdue, delay = e2.is_due()
        assert not isdue
        assert delay == NEVER_CHECK_TIMEOUT


@pytest.mark.django_db
@pytest.mark.parametrize('tz_aware', [True, False])
@pytest.mark.parametrize('use_tz', [True, False])
class test_time_zone_settings(SchedulerCase):
    """Every USE_TZ / DJANGO_CELERY_BEAT_TZ_AWARE combination (#47, #48)."""

    @pytest.fixture(autouse=True)
    def time_zone_settings(self, use_tz, tz_aware):
        self.app.conf.timezone = 'Asia/Tokyo'  # UTC+9
        self.app.conf.beat_schedule = {}
        self.app.conf.result_expires = None
        with override_settings(
            USE_TZ=use_tz, TIME_ZONE='Asia/Tokyo',
            DJANGO_CELERY_BEAT_TZ_AWARE=tz_aware,
        ):
            yield

    def _entry(self, **kwargs):
        m = self.create_model_interval(
            schedule(timedelta(seconds=10)), **kwargs)
        m.save()
        # timezone.now() is how Django and the admin fill these fields.
        PeriodicTask.objects.filter(pk=m.pk).update(
            date_changed=timezone.now() - timedelta(minutes=1))
        m = PeriodicTask.objects.get(pk=m.pk)
        return m, schedulers.ModelEntry(m, app=self.app)

    def test_run_state_survives_saving(self):
        m, e = self._entry()
        before = datetime.now(dt_timezone.utc)
        e = next(e)
        e.save()

        m = PeriodicTask.objects.get(pk=m.pk)
        assert m.total_run_count == 1
        e = schedulers.ModelEntry(m, app=self.app)
        assert abs(maybe_make_aware(e.last_run_at) - before) \
            < timedelta(seconds=5)
        assert not e.is_due().is_due

    def test_start_time(self):
        _, e = self._entry(start_time=timezone.now() - timedelta(hours=1))
        assert e.is_due().is_due

        _, e = self._entry(start_time=timezone.now() + timedelta(hours=1))
        isdue, delay = e.is_due()
        assert not isdue
        assert 3590 <= delay <= 3600

    def test_start_time_of_crontab(self):
        m = self.create_model_crontab(
            crontab(minute='0'),
            start_time=timezone.now() + timedelta(hours=1))
        m.save()
        m = PeriodicTask.objects.get(pk=m.pk)
        isdue, delay = schedulers.ModelEntry(m, app=self.app).is_due()
        assert not isdue
        assert 3590 <= delay <= 7200

    def test_expires(self):
        m, e = self._entry(expires=timezone.now() + timedelta(hours=1))
        assert e.is_due().is_due
        # The worker and the admin action get the same moment.
        for options in (e.options, PeriodicTaskAdmin._send_options(m)):
            remaining = options['expires'] - datetime.now(dt_timezone.utc)
            assert timedelta(minutes=59) < remaining <= timedelta(hours=1)

        m, e = self._entry(expires=timezone.now() - timedelta(hours=1))
        assert not e.is_due().is_due
        m.refresh_from_db()
        assert m.enabled is False
        assert 'expires' not in PeriodicTaskAdmin._send_options(m)

    def test_clocked(self):
        for minutes, expected in ((-1, True), (60, False)):
            clocked_time = timezone.now() + timedelta(minutes=minutes)
            row = ClockedSchedule.objects.create(clocked_time=clocked_time)
            row.refresh_from_db()
            assert row.schedule.is_due(None).is_due is expected
            # Reading the schedule back finds the same row.
            assert ClockedSchedule.from_schedule(row.schedule) == row

    def test_beat_runs_and_syncs(self):
        m, _ = self._entry()
        with patch.object(self.app, 'send_task') as send:
            s = schedulers.DatabaseScheduler(app=self.app)
            s.tick()
            s.sync()
        assert send.call_count == 1
        m.refresh_from_db()
        assert m.total_run_count == 1


@pytest.mark.django_db
class test_DatabaseSchedulerFromAppConf(SchedulerCase):
    Scheduler = TrackingScheduler

    @pytest.fixture(autouse=True)
    def setup_scheduler(self, app):
        self.app = app

        self.entry_name, entry = self.create_conf_entry()
        self.app.conf.beat_schedule = {self.entry_name: entry}
        self.m1 = PeriodicTask(name=self.entry_name,
                               interval=self.create_interval_schedule())

    def test_constructor(self):
        s = self.Scheduler(app=self.app)

        assert isinstance(s._dirty, set)
        assert s._last_sync is None
        assert s.sync_every

    def test_periodic_task_model_enabled_schedule(self):
        s = self.Scheduler(app=self.app)
        sched = s.schedule
        assert len(sched) == 2
        assert 'celery.backend_cleanup' in sched
        assert self.entry_name in sched
        for n, e in sched.items():
            assert isinstance(e, s.Entry)
            if n == 'celery.backend_cleanup':
                assert e.options['expires'] == 12 * 3600
                assert e.model.expires is None
                assert e.model.expire_seconds == 12 * 3600

    def test_periodic_task_model_disabled_schedule(self):
        self.m1.enabled = False
        self.m1.save()

        s = self.Scheduler(app=self.app)
        sched = s.schedule
        assert sched
        assert len(sched) == 1
        assert 'celery.backend_cleanup' in sched
        assert self.entry_name not in sched

    def test_periodic_task_model_schedule_type_change(self):
        self.m1.interval = None
        self.m1.crontab = self.create_crontab_schedule()
        self.m1.save()

        self.Scheduler(app=self.app)
        self.m1.refresh_from_db()
        assert self.m1.interval
        assert self.m1.crontab is None

    def _conf_with_options(self, **options):
        entry = self.app.conf.beat_schedule[self.entry_name]
        entry['options'] = dict(entry['options'], **options)
        self.app.conf.beat_schedule = {self.entry_name: entry}
        return entry

    def test_extra_options_from_beat_schedule_are_sent(self):
        """Regression for celery/django-celery-beat#954."""
        self._conf_with_options(MessageGroupId='reminders',
                                delivery_mode=2)

        s = self.Scheduler(app=self.app)
        entry = s.schedule[self.entry_name]

        assert entry.options['MessageGroupId'] == 'reminders'
        assert entry.options['delivery_mode'] == 2
        assert entry.options['queue'] == 'extra_queue'

        sent = {}
        s.app.send_task = lambda *args, **kwargs: sent.update(kwargs)
        s.apply_async(entry, producer=None, advance=False)
        assert sent['MessageGroupId'] == 'reminders'

    def test_database_columns_win_over_beat_schedule(self):
        self._conf_with_options(MessageGroupId='g1')
        self.Scheduler(app=self.app)
        PeriodicTask.objects.filter(name=self.entry_name).update(
            queue='edited_in_admin')

        model = PeriodicTask.objects.get(name=self.entry_name)
        entry = self.Scheduler.Entry(model, app=self.app)

        assert entry.options['queue'] == 'edited_in_admin'
        assert entry.options['MessageGroupId'] == 'g1'

    def test_beat_schedule_options_need_matching_task(self):
        self._conf_with_options(MessageGroupId='g1')
        self.Scheduler(app=self.app)
        PeriodicTask.objects.filter(name=self.entry_name).update(
            task='another.task')

        model = PeriodicTask.objects.get(name=self.entry_name)
        entry = self.Scheduler.Entry(model, app=self.app)

        assert 'MessageGroupId' not in entry.options

    def _start_beat(self, *names, **entry_options):
        self.app.conf.result_expires = None
        self.app.conf.beat_schedule = {
            name: {'task': f'tasks.{name}', 'schedule': 60, **entry_options}
            for name in names
        }
        return schedulers.DatabaseScheduler(app=self.app)

    def test_removed_task_stays_enabled_by_default(self):
        self._start_beat('a', 'b')
        s = self._start_beat('a')
        assert {'a', 'b'} <= set(s.schedule)

    @override_settings(DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS=True)
    def test_removed_task_is_disabled(self):
        by_hand = self.create_model_interval(schedule(timedelta(seconds=60)))
        by_hand.save()
        self._start_beat('a', 'b')
        PeriodicTask.objects.filter(name='b').update(
            last_run_at=timezone.now())

        s = self._start_beat('a')

        assert 'a' in s.schedule
        assert by_hand.name in s.schedule
        assert 'b' not in s.schedule
        b = PeriodicTask.objects.get(name='b')
        assert b.enabled is False
        assert b.last_run_at is None

        # Back in the settings: enabled again.
        s = self._start_beat('a', 'b')
        assert 'b' in s.schedule
        assert PeriodicTask.objects.get(name='b').enabled is True

    @override_settings(DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS=True)
    def test_removed_task_enabled_by_hand_stays_enabled(self):
        self._start_beat('a', 'b')
        self._start_beat('a')
        PeriodicTask.objects.filter(name='b').update(enabled=True)
        assert 'b' in self._start_beat('a').schedule

    @override_settings(DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS=True)
    def test_task_disabled_by_hand_is_not_enabled_by_beat(self):
        self._start_beat('a')
        PeriodicTask.objects.filter(name='a').update(enabled=False)
        assert 'a' not in self._start_beat('a').schedule
        self._start_beat()
        assert 'a' not in self._start_beat('a').schedule

    @override_settings(DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS=True)
    def test_entry_that_cannot_be_loaded_is_not_removed(self):
        self._start_beat('a')
        self._start_beat('a', args=object())
        assert PeriodicTask.objects.get(name='a').enabled is True

    def test_entry_without_beat_schedule_has_no_extra_options(self):
        self.app.conf.beat_schedule = {}
        model = self.create_model_interval(schedule(timedelta(seconds=10)))
        model.save()

        entry = self.Scheduler.Entry(model, app=self.app)

        assert set(entry.options) <= {
            'queue', 'exchange', 'routing_key', 'priority', 'expires',
            'headers'}


@pytest.mark.django_db
class test_DatabaseScheduler(SchedulerCase):
    Scheduler = TrackingScheduler

    @pytest.fixture(autouse=True)
    def setup_scheduler(self, app):
        self.app = app
        self.app.conf.beat_schedule = {}

        self.m1 = self.create_model_interval(
            schedule(timedelta(seconds=10)))
        self.m1.save()
        self.m1.refresh_from_db()

        self.m2 = self.create_model_interval(
            schedule(timedelta(minutes=20)))
        self.m2.save()
        self.m2.refresh_from_db()

        self.m3 = self.create_model_crontab(
            crontab(minute='2,4,5'))
        self.m3.save()
        self.m3.refresh_from_db()

        self.m4 = self.create_model_solar(
            solar('solar_noon', 48.06, 12.86))
        self.m4.save()
        self.m4.refresh_from_db()

        # disabled, should not be in schedule
        self.m5 = self.create_model_interval(
            schedule(timedelta(seconds=1)))
        self.m5.enabled = False
        self.m5.save()

        # near future time (should be in schedule)
        now = datetime.now()
        two_minutes_later = now + timedelta(minutes=2)
        dt_aware = make_aware(
            datetime(
                day=two_minutes_later.day,
                month=two_minutes_later.month,
                year=two_minutes_later.year,
                hour=two_minutes_later.hour,
                minute=two_minutes_later.minute
            )
        )
        self.m6 = self.create_model_clocked(
            clocked(dt_aware)
        )
        self.m6.save()
        self.m6.refresh_from_db()

        # distant future time (should not be in schedule)
        ten_minutes_later = now + timedelta(minutes=10)
        distant_dt_aware = make_aware(
            datetime(
                day=ten_minutes_later.day,
                month=ten_minutes_later.month,
                year=ten_minutes_later.year,
                hour=ten_minutes_later.hour,
                minute=ten_minutes_later.minute
            )
        )
        self.m7 = self.create_model_clocked(
            clocked(distant_dt_aware)
        )
        self.m7.save()
        self.m7.refresh_from_db()

        now_hour = timezone.localtime(timezone.now()).hour
        # near future time (should be in schedule)
        self.m8 = self.create_model_crontab(
            crontab(hour=str(now_hour)))
        self.m8.save()
        self.m8.refresh_from_db()
        self.m9 = self.create_model_crontab(
            crontab(hour=str((now_hour + 1) % 24)))
        self.m9.save()
        self.m9.refresh_from_db()
        self.m10 = self.create_model_crontab(
            crontab(hour=str((now_hour - 1) % 24)))
        self.m10.save()
        self.m10.refresh_from_db()

        # distant future time (should not be in schedule)
        self.m11 = self.create_model_crontab(
            crontab(hour=str((now_hour + 3) % 24)))
        self.m11.save()
        self.m11.refresh_from_db()

        self.s = self.Scheduler(app=self.app)

    def test_constructor(self):
        assert isinstance(self.s._dirty, set)
        assert self.s._last_sync is None
        assert self.s.sync_every

    def test_all_as_schedule(self):
        sched = self.s.schedule
        assert sched

        # Check for presence of standard tasks
        expected_task_names = {
            self.m1.name,  # interval task
            self.m2.name,  # interval task
            self.m3.name,  # crontab task
            self.m4.name,  # solar task
            self.m6.name,  # clocked task (near future)
            self.m8.name,  # crontab task (current hour)
            self.m9.name,  # crontab task (current hour + 1)
            self.m10.name,  # crontab task (current hour - 1)
            'celery.backend_cleanup'  # auto-added by system
        }

        # The distant future crontab task (hour + 3) should be excluded
        distant_task_name = self.m11.name

        # But if it's hour is 4 (or converts to 4 after timezone adjustment),
        # it would be included because of the special handling for hour=4
        current_hour = timezone.localtime(timezone.now()).hour
        is_hour_four_task = False

        # Check if the task would have hour 4.
        if self.m11.crontab.hour == '4' or (current_hour + 3) % 24 == 4:
            is_hour_four_task = True

        # Add to expected tasks if it's an hour=4 task
        if is_hour_four_task:
            expected_task_names.add(distant_task_name)

        # Verify all expected tasks are present in the schedule
        schedule_task_names = set(sched.keys())
        assert schedule_task_names == expected_task_names, (
            f"Task mismatch. Expected: {expected_task_names}, "
            f"Got: {schedule_task_names}"
        )

        # Verify all entries are the right type
        for n, e in sched.items():
            assert isinstance(e, self.s.Entry)

    def _unloadable_errors(self, caplog, name):
        return [
            r for r in caplog.records
            if r.levelno >= logging.ERROR and r.exc_info
            and name in r.getMessage()
        ]

    def test_all_as_schedule_logs_task_with_invalid_headers(self, caplog):
        # The admin form validates args and kwargs as JSON, not headers.
        m = self.create_model_interval(
            schedule(timedelta(seconds=10)), headers="{'x': 1}")
        m.save()

        with caplog.at_level(logging.DEBUG):
            sched = self.s.all_as_schedule()

        assert m.name not in sched
        assert self._unloadable_errors(caplog, m.name)

    def test_all_as_schedule_logs_task_with_invalid_crontab(self, caplog):
        # A list saved through the ORM is stored as its str() (#433).
        cron = CrontabSchedule.objects.create(
            minute='0', hour='*', day_of_week=[1, 2, 3])
        m = self.create_model(crontab=cron)
        m.save()

        with caplog.at_level(logging.DEBUG):
            sched = self.s.all_as_schedule()

        assert m.name not in sched
        assert self._unloadable_errors(caplog, m.name)

    def test_all_as_schedule_logs_task_with_unparsable_crontab(self, caplog):
        # crontab_parser raises ParseException, which is not a ValueError.
        cron = CrontabSchedule.objects.create(minute='1,,2', hour='*')
        m = self.create_model(crontab=cron)
        m.save()

        with caplog.at_level(logging.DEBUG):
            sched = self.s.all_as_schedule()

        assert m.name not in sched
        assert {self.m1.name, self.m2.name, self.m3.name} <= set(sched)
        assert self._unloadable_errors(caplog, m.name)

    def test_crontab_that_never_occurs_does_not_stop_beat(self, caplog):
        # Saved through the ORM (or before it was validated): 31 February.
        cron = CrontabSchedule.objects.create(
            minute='0', hour='*', day_of_month='31', month_of_year='2')
        m = self.create_model(crontab=cron)
        m.save()

        with caplog.at_level(logging.DEBUG), \
                patch.object(self.s, 'apply_entry'):
            self.s.tick()

        assert m.name not in self.s.schedule
        assert {self.m1.name, self.m2.name, self.m3.name} <= set(
            self.s.schedule)
        assert self._unloadable_errors(caplog, m.name)

    def test_all_as_schedule_skips_unloadable_task_keeps_others(self):
        m = self.create_model_interval(
            schedule(timedelta(seconds=10)), headers="{'x': 1}")
        m.save()

        sched = self.s.all_as_schedule()

        assert m.name not in sched
        assert {self.m1.name, self.m2.name, self.m3.name} <= set(sched)
        m.refresh_from_db()
        assert m.enabled

    def test_all_as_schedule_valid_tasks_log_no_error(self, caplog):
        with caplog.at_level(logging.DEBUG):
            sched = self.s.all_as_schedule()

        assert self.m1.name in sched
        assert not [
            r for r in caplog.records if r.levelno >= logging.ERROR
        ]

    def test_enabled_models_qs_avoids_outer_join_for_clocked_tasks(self):
        queryset = self.s.enabled_models_qs()

        candidate_names = set(
            queryset.filter(
                id__in=[self.m1.id, self.m5.id, self.m6.id, self.m7.id]
            ).values_list('name', flat=True)
        )

        assert candidate_names == {self.m1.name, self.m6.name}
        sql = str(queryset.query).upper()
        assert 'LEFT OUTER JOIN' not in sql
        assert 'LEFT JOIN' not in sql
        assert ('NOT EXISTS' in sql) or ('NOT (EXISTS' in sql)

    def test_enabled_models_qs_includes_clocked_cutoff(self):
        fixed_now = make_aware(datetime(2026, 1, 1, 12, 0))
        cutoff = fixed_now + timedelta(
            seconds=schedulers.SCHEDULE_SYNC_MAX_INTERVAL
        )
        past = self.create_model_clocked(
            clocked(fixed_now - timedelta(seconds=1))
        )
        at_cutoff = self.create_model_clocked(clocked(cutoff))
        after_cutoff = self.create_model_clocked(
            clocked(cutoff + timedelta(seconds=1))
        )
        for model in (past, at_cutoff, after_cutoff):
            model.save()

        with patch('django_celery_beat.schedulers.now', return_value=fixed_now):
            candidate_names = set(
                self.s.enabled_models_qs()
                .filter(id__in=[past.id, at_cutoff.id, after_cutoff.id])
                .values_list('name', flat=True)
            )

        assert candidate_names == {past.name, at_cutoff.name}

    def test_enabled_models_qs_preserves_schedule_prefetches(
        self, django_assert_num_queries
    ):
        models = list(
            self.s.enabled_models_qs().filter(
                id__in=[self.m1.id, self.m3.id, self.m4.id, self.m6.id]
            )
        )

        assert {model.name for model in models} == {
            self.m1.name, self.m3.name, self.m4.name, self.m6.name
        }
        with django_assert_num_queries(0):
            for model in models:
                model.interval
                model.crontab
                model.solar
                model.clocked

    def test_schedule_changed(self):
        self.m2.args = '[16, 16]'
        self.m2.save()
        e2 = self.s.schedule[self.m2.name]
        assert e2.args == [16, 16]

        self.m1.args = '[32, 32]'
        self.m1.save()
        e1 = self.s.schedule[self.m1.name]
        assert e1.args == [32, 32]
        e1 = self.s.schedule[self.m1.name]
        assert e1.args == [32, 32]

        self.m3.delete()
        with pytest.raises(KeyError):
            self.s.schedule.__getitem__(self.m3.name)

    def test_first_task_in_empty_database_is_detected(self):
        PeriodicTask.objects.all().delete()
        PeriodicTasks.objects.all().delete()
        self.app.conf.result_expires = None
        self.app.conf.beat_schedule = {}
        s = self.Scheduler(app=self.app)
        assert not s.schedule
        assert PeriodicTasks.last_change() is None

        m = self.create_model_interval(schedule(timedelta(seconds=10)))
        m.save()
        assert m.name in s.schedule

        # Nothing else changed: no further reload.
        flushed = s.flushed
        assert m.name in s.schedule
        assert s.flushed == flushed

    def test_first_task_survives_database_error_while_reloading(self):
        PeriodicTask.objects.all().delete()
        PeriodicTasks.objects.all().delete()
        self.app.conf.result_expires = None
        s = self.Scheduler(app=self.app)
        m = self.create_model_interval(schedule(timedelta(seconds=10)))
        m.save()

        with patch.object(s, 'enabled_models',
                          side_effect=OperationalError('Lost connection')):
            assert m.name not in s.schedule
        assert m.name in s.schedule

    def test_should_sync(self):
        assert self.s.should_sync()
        self.s._last_sync = monotonic()
        assert not self.s.should_sync()
        self.s._last_sync -= self.s.sync_every
        assert self.s.should_sync()

    def test_reserve(self):
        e1 = self.s.schedule[self.m1.name]
        self.s.schedule[self.m1.name] = self.s.reserve(e1)
        assert self.s.flushed == 1

        e2 = self.s.schedule[self.m2.name]
        self.s.schedule[self.m2.name] = self.s.reserve(e2)
        assert self.s.flushed == 1
        assert self.m2.name in self.s._dirty

    def test_changes_are_checked_at_most_once_per_interval(self):
        with override_settings(DJANGO_CELERY_BEAT_SCHEDULE_CHECK_INTERVAL=60):
            self.s._last_change_check = None
            with patch.object(self.s, 'schedule_changed',
                              return_value=False) as changed:
                for _ in range(20):
                    self.s.schedule
                assert changed.call_count == 1

                self.s._last_change_check -= 60
                self.s.schedule
                assert changed.call_count == 2

            # A change made in between is found by the next check.
            self.m2.args = '[16, 16]'
            self.m2.save()
            assert self.s.schedule[self.m2.name].args == [2, 2]
            self.s._last_change_check -= 60
            assert self.s.schedule[self.m2.name].args == [16, 16]

    def test_changes_are_checked_every_time_without_interval(self):
        with patch.object(self.s, 'schedule_changed',
                          return_value=False) as changed:
            for _ in range(3):
                self.s.schedule
        assert changed.call_count == 3

    def test_sync_not_saves_last_run_at_while_schedule_changed(self):
        # Update e1 last_run_at and add to dirty
        e1 = self.s.schedule[self.m2.name]
        time.sleep(3)
        e1.model.last_run_at = e1._default_now()
        self.s._dirty.add(e1.model.name)

        # Record e1 pre sync last_run_at
        e1_pre_sync_last_run_at = e1.model.last_run_at

        # Set schedule_changed() == True
        self.s._last_timestamp = monotonic()
        # Do sync
        self.s.sync()

        # Record e1 post sync last_run_at
        e1_m = PeriodicTask.objects.get(pk=e1.model.pk)
        e1_post_sync_last_run_at = e1_m.last_run_at

        # Check
        assert e1_pre_sync_last_run_at == e1_post_sync_last_run_at

    def test_sync_saves_last_run_at(self):
        e1 = self.s.schedule[self.m2.name]
        last_run = e1.last_run_at
        last_run2 = last_run - timedelta(days=1)
        e1.model.last_run_at = last_run2
        self.s._dirty.add(self.m2.name)
        self.s.sync()

        e2 = self.s.schedule[self.m2.name]
        assert e2.last_run_at == last_run2

    def test_sync_syncs_before_save(self):
        # Get the entry for m2
        e1 = self.s.schedule[self.m2.name]

        # Increment the entry (but make sure it doesn't sync)
        self.s._last_sync = monotonic()
        e2 = self.s.schedule[e1.name] = self.s.reserve(e1)
        assert self.s.flushed == 1

        # Fetch the raw object from db, change the args
        # and save the changes.
        m2 = PeriodicTask.objects.get(pk=self.m2.pk)
        m2.args = '[16, 16]'
        m2.save()

        # get_schedule should now see the schedule has changed.
        # and also sync the dirty objects.
        e3 = self.s.schedule[self.m2.name]
        assert self.s.flushed == 2
        assert e3.last_run_at == e2.last_run_at
        assert e3.args == [16, 16]

    def test_database_error_during_sync_does_not_redispatch_task_on_next_tick(self):
        # Disable m1 - its 10s interval would outrace m2 to the heap top
        # on slow runs
        self.m1.enabled = False
        self.m1.save()

        # Initial state: m2 starts overdue (interval is 20min,
        # last run 30min ago)
        m2 = PeriodicTask.objects.get(pk=self.m2.pk)
        m2.last_run_at = timezone.now() - timedelta(minutes=30)
        m2.save()

        with patch.object(self.s, 'apply_entry') as apply_entry:
            # First tick: m2 fires.
            self.s.tick()
            PeriodicTasks.update_changed()

            with patch.object(schedulers.ModelEntry, 'save',
                              side_effect=DatabaseError('boom')):
                # Second tick: must not re-dispatch m2
                self.s.tick()

        m2_dispatches = [
            call for call in apply_entry.call_args_list
            if call.args and call.args[0].name == self.m2.name
        ]
        assert len(m2_dispatches) == 1

    def test_sync_keeps_only_failed_entries_dirty_after_partial_success(self):
        # reserve() advances each entry and adds it to _dirty.
        self.s.reserve(self.s.schedule[self.m1.name])
        self.s.reserve(self.s.schedule[self.m2.name])

        saved = []

        def fake_save(entry):
            saved.append(entry.name)
            if entry.name == self.m2.name:
                raise ObjectDoesNotExist('gone')
            # m1: succeed (no-op)

        with patch.object(schedulers.ModelEntry, 'save', autospec=True,
                          side_effect=fake_save):
            self.s.sync()

        assert set(saved) == {self.m1.name, self.m2.name}
        assert self.s._dirty == {self.m2.name}

    def test_refresh_schedule_skips_dirty_entry_missing_from_db(self):
        # reserve() advances m2 and marks it dirty.
        self.s.reserve(self.s.schedule[self.m2.name])
        assert self.m2.name in self.s._dirty

        # The dirty entry is deleted before it gets synced, so it's
        # absent from the freshly loaded schedule.
        PeriodicTask.objects.filter(pk=self.m2.pk).delete()

        fresh = self.s._refresh_schedule()
        # The stale dirty entry is skipped, not carried over or raised on.
        assert self.m2.name not in fresh

    def test_periodic_task_disabled_and_enabled(self):
        # Get the entry for m2
        e1 = self.s.schedule[self.m2.name]

        # Increment the entry (but make sure it doesn't sync)
        self.s._last_sync = monotonic()
        self.s.schedule[e1.name] = self.s.reserve(e1)
        assert self.s.flushed == 1

        # Fetch the raw object from db, change the args
        # and save the changes.
        m2 = PeriodicTask.objects.get(pk=self.m2.pk)
        m2.enabled = False
        m2.save()

        # get_schedule should now see the schedule has changed.
        # and remove entry for m2
        assert self.m2.name not in self.s.schedule
        assert self.s.flushed == 2

        m2.enabled = True
        m2.save()

        # get_schedule should now see the schedule has changed.
        # and add entry for m2
        assert self.m2.name in self.s.schedule
        assert self.s.flushed == 3

    def test_periodic_task_disabled_while_reserved(self):
        # Get the entry for m2
        e1 = self.s.schedule[self.m2.name]

        # Increment the entry (but make sure it doesn't sync)
        self.s._last_sync = monotonic()
        e2 = self.s.schedule[e1.name] = self.s.reserve(e1)
        assert self.s.flushed == 1

        # Fetch the raw object from db, change the args
        # and save the changes.
        m2 = PeriodicTask.objects.get(pk=self.m2.pk)
        m2.enabled = False
        m2.save()

        # reserve is called because the task gets called from
        # tick after the database change is made
        self.s.reserve(e2)

        # get_schedule should now see the schedule has changed.
        # and remove entry for m2
        assert self.m2.name not in self.s.schedule
        assert self.s.flushed == 2

    def _send_one_off(self, **kwargs):
        PeriodicTask.objects.all().delete()
        m = self.create_model(one_off=True, **kwargs)
        m.save()
        # date_changed is where beat starts counting: make it due now.
        PeriodicTask.objects.filter(pk=m.pk).update(
            date_changed=timezone.now() - timedelta(minutes=1))
        s = self.Scheduler(app=self.app)
        s._last_sync = monotonic()  # no regular sync
        with patch.object(self.app, 'send_task') as send:
            s.tick()
        return m, s, send

    def _one_off_schedules(self):
        interval = IntervalSchedule.objects.create(every=5, period='seconds')
        clocked_time = ClockedSchedule.objects.create(
            clocked_time=timezone.now() - timedelta(seconds=5))
        return {'interval': interval}, {'clocked': clocked_time}

    def test_one_off_is_not_sent_again_after_beat_was_killed(self):
        for kwargs in self._one_off_schedules():
            m, s, send = self._send_one_off(**kwargs)
            assert send.call_count == 1
            assert m.name not in s._dirty
            m.refresh_from_db()
            assert m.total_run_count == 1
            assert m.last_run_at

            # s is dropped without sync(), as when the process is killed.
            restarted = self.Scheduler(app=self.app)
            with patch.object(self.app, 'send_task') as send:
                restarted.tick()
            assert not send.called
            m.refresh_from_db()
            assert m.enabled is False

    def test_one_off_stays_dirty_when_it_cannot_be_saved(self):
        kwargs, _ = self._one_off_schedules()
        with patch.object(EntryTrackSave, 'save',
                          side_effect=OperationalError('Lost connection')):
            m, s, send = self._send_one_off(**kwargs)
        assert send.call_count == 1
        assert m.name in s._dirty

        s.sync()
        m.refresh_from_db()
        assert m.total_run_count == 1

    def test_recurring_task_is_not_saved_on_every_run(self):
        e = self.s.schedule[self.m1.name]
        self.s._last_sync = monotonic()
        self.s.reserve(e)
        with patch.object(self.app, 'send_task'):
            self.s.apply_async(e, advance=False)
        assert self.m1.name in self.s._dirty

    def test_sync_not_dirty(self):
        self.s._dirty.clear()
        self.s.sync()

    def test_sync_object_gone(self):
        self.s._dirty.add('does-not-exist')
        self.s.sync()

    def _reserve_then_race(self, race):
        """Reserve m2 and run ``race`` after save() has loaded its row."""
        self.s.reserve(self.s.schedule[self.m2.name])
        manager = PeriodicTask._default_manager
        original_get = type(manager.all()).get

        def get_then_race(queryset, *args, **kwargs):
            obj = original_get(queryset, *args, **kwargs)
            if obj.pk == self.m2.pk:
                race()
            return obj

        return patch.object(type(manager.all()), 'get', get_then_race)

    def test_sync_does_not_recreate_task_deleted_while_saving(self):
        # m1 is dirty too and must be saved whatever happens to m2.
        self.s.reserve(self.s.schedule[self.m1.name])

        with self._reserve_then_race(
            PeriodicTask.objects.filter(pk=self.m2.pk).delete
        ):
            self.s.sync()

        assert not PeriodicTask.objects.filter(name=self.m2.name).exists()
        self.m1.refresh_from_db()
        assert self.m1.total_run_count == 1

    def test_save_raises_does_not_exist_for_deleted_task(self):
        entry = self.s.schedule[self.m2.name]

        with self._reserve_then_race(
            PeriodicTask.objects.filter(pk=self.m2.pk).delete
        ), pytest.raises(PeriodicTask.DoesNotExist):
            entry.save()

    def test_save_keeps_error_when_task_still_exists(self):
        entry = self.s.schedule[self.m2.name]

        with patch.object(PeriodicTask, 'save',
                          side_effect=DatabaseError('boom')), \
                pytest.raises(DatabaseError, match='boom'):
            entry.save()

    def test_sync_keeps_edits_made_while_saving(self):
        def edit():
            PeriodicTask.objects.filter(pk=self.m2.pk).update(
                args='[16, 16]', enabled=False)

        before = self.m2.date_changed
        with self._reserve_then_race(edit):
            self.s.sync()

        self.m2.refresh_from_db()
        assert self.m2.args == '[16, 16]'
        assert self.m2.enabled is False
        assert self.m2.total_run_count == 1
        assert self.m2.date_changed > before

    def test_sync_rollback_on_save_error(self):
        self.s.schedule[self.m1.name] = EntrySaveRaises(self.m1, app=self.app)
        self.s._dirty.add(self.m1.name)
        with pytest.raises(RuntimeError):
            self.s.sync()

    def test_update_scheduler_heap_invalidation(self, monkeypatch):
        # mock "schedule_changed" to always trigger update for
        # all calls to schedule, as a change may occur at any moment
        monkeypatch.setattr(self.s, 'schedule_changed', lambda: True)
        self.s.tick()

    @pytest.mark.parametrize('error', [OperationalError, InterfaceError])
    def test_tick_survives_database_error_while_reloading(self, error):
        with patch.object(self.s, 'apply_entry'):
            self.s.tick()
            before = self.s._schedule

            new = self.create_model_interval(schedule(timedelta(seconds=10)))
            new.save()

            with patch.object(self.s, 'enabled_models',
                              side_effect=error('Lost connection')) as load:
                self.s.tick()
                assert load.called
            # The tasks that were already loaded are kept.
            assert self.s._schedule is before

            # The database is back: the missed change is picked up at once.
            self.s.tick()
        assert new.name in self.s._schedule

    def test_forced_sync_is_retried_after_database_error(self):
        self.s.schedule
        overdue = self.s._last_full_sync - timedelta(
            seconds=schedulers.SCHEDULE_SYNC_MAX_INTERVAL + 1)
        self.s._last_full_sync = overdue

        with patch.object(self.s, 'enabled_models',
                          side_effect=OperationalError('Lost connection')):
            self.s.schedule
        assert self.s._last_full_sync == overdue

        self.s.schedule
        assert self.s._last_full_sync > overdue

    def test_database_error_on_initial_read_is_raised(self):
        # Without any schedule loaded there is nothing to fall back to.
        with patch.object(schedulers.DatabaseScheduler, 'enabled_models',
                          side_effect=OperationalError('Lost connection')), \
                pytest.raises(OperationalError):
            self.Scheduler(app=self.app)

    def test_heap_size_is_constant(self, monkeypatch):
        # heap size is constant unless the schedule changes
        monkeypatch.setattr(self.s, 'schedule_changed', lambda: True)
        expected_heap_size = len(self.s.schedule.values())
        self.s.tick()
        assert len(self.s._heap) == expected_heap_size
        self.s.tick()
        assert len(self.s._heap) == expected_heap_size

    def test_scheduler_schedules_equality_on_change(self, monkeypatch):
        monkeypatch.setattr(self.s, 'schedule_changed', lambda: False)
        assert self.s.schedules_equal(self.s.schedule, self.s.schedule)

        monkeypatch.setattr(self.s, 'schedule_changed', lambda: True)
        assert not self.s.schedules_equal(
            self.s.schedule, self.s.schedule
        )

    def test_heap_does_not_dispatch_disabled_entry(self, monkeypatch):
        now = self.app.now()
        monkeypatch.setattr(self.app, 'now', lambda: now)
        monkeypatch.setattr(EntryTrackSave, 'default_now', lambda entry: now)
        monkeypatch.setattr(EntryTrackSave, '_default_now', lambda entry: now)
        monkeypatch.setattr('django_celery_beat.models.now', lambda: now)

        interval = schedule(timedelta(seconds=10))
        disabled = self.create_model_interval(interval, enabled=False)
        disabled.save()
        enabled = self.create_model_interval(interval)
        enabled.last_run_at = now - timedelta(seconds=11)
        enabled.save()

        disabled_entry = EntryTrackSave(disabled, self.app)
        enabled_entry = EntryTrackSave(enabled, self.app)
        s = self.Scheduler(app=self.app)
        monkeypatch.setattr(s, 'schedule_changed', lambda: False)
        s.schedule.clear()
        s.schedule[disabled_entry.name] = disabled_entry
        s.schedule[enabled_entry.name] = enabled_entry

        apply_entry = MagicMock()
        monkeypatch.setattr(s, 'apply_entry', apply_entry)
        monkeypatch.setattr(s, 'producer', MagicMock())
        for _ in range(len(s.schedule) * 8):
            tick_interval = s.tick()
            now += timedelta(seconds=max(tick_interval, 0) + 0.01)

        # Heap ordering can change when Celery retries a disabled entry.
        # Check dispatches rather than requiring that entry to block the heap.
        assert apply_entry.called
        assert {call.args[0].name for call in apply_entry.call_args_list} == {
            enabled_entry.name,
        }
        assert disabled.total_run_count == 0
        assert enabled.total_run_count > 0

    def test_starttime_trigger(self, monkeypatch):
        # Ensure there is no heap block in case of new task with start_time
        PeriodicTask.objects.all().delete()
        s = self.Scheduler(app=self.app)
        assert not s._heap
        m1 = self.create_model_interval(schedule(timedelta(seconds=3)))
        m1.save()
        s.tick()
        assert len(s._heap) == 2
        m2 = self.create_model_interval(
            schedule(timedelta(days=1)),
            start_time=make_aware(
                datetime.now() + timedelta(seconds=2)))
        m2.save()
        s.tick()
        assert s._heap[0][2].name == m2.name
        assert len(s._heap) == 3
        assert s._heap[0]
        time.sleep(2)
        s.tick()
        assert s._heap[0]
        assert s._heap[0][2].name == m1.name

    def test_crontab_with_start_time_between_now_and_crontab(self, app):
        now = app.now()
        delay_minutes = 2

        test_start_time = now + timedelta(minutes=delay_minutes)

        crontab_time = test_start_time + timedelta(minutes=delay_minutes)

        task = self.create_model_crontab(
            crontab(minute=f'{crontab_time.minute}'),
            start_time=test_start_time)

        entry = EntryTrackSave(task, app=app)

        is_due, next_check = entry.is_due()

        expected_delay = 2 * delay_minutes * 60

        assert not is_due
        assert next_check == pytest.approx(expected_delay, abs=60)

    def test_crontab_with_start_time_after_crontab(self, app):
        now = app.now()

        delay_minutes = 2

        crontab_time = now + timedelta(minutes=delay_minutes)

        test_start_time = crontab_time + timedelta(minutes=delay_minutes)

        task = self.create_model_crontab(
            crontab(minute=f'{crontab_time.minute}'),
            start_time=test_start_time)

        entry = EntryTrackSave(task, app=app)

        is_due, next_check = entry.is_due()

        expected_delay = delay_minutes * 60 + 3600

        assert not is_due
        assert next_check == pytest.approx(expected_delay, abs=60)

    def test_crontab_with_start_time_different_time_zone(self, app):
        now = app.now()

        delay_minutes = 2

        test_start_time = now + timedelta(minutes=delay_minutes)

        crontab_time = test_start_time + timedelta(minutes=delay_minutes)

        tz = ZoneInfo('Asia/Shanghai')
        test_start_time = test_start_time.astimezone(tz)

        task = self.create_model_crontab(
            crontab(minute=f'{crontab_time.minute}'),
            start_time=test_start_time)

        entry = EntryTrackSave(task, app=app)

        is_due, next_check = entry.is_due()

        expected_delay = 2 * delay_minutes * 60

        assert not is_due
        assert next_check == pytest.approx(expected_delay, abs=60)

        now = app.now()

        crontab_time = now + timedelta(minutes=delay_minutes)

        test_start_time = crontab_time + timedelta(minutes=delay_minutes)

        tz = ZoneInfo('Asia/Shanghai')
        test_start_time = test_start_time.astimezone(tz)

        task = self.create_model_crontab(
            crontab(minute=f'{crontab_time.minute}'),
            start_time=test_start_time)

        entry = EntryTrackSave(task, app=app)

        is_due, next_check = entry.is_due()

        expected_delay = delay_minutes * 60 + 3600

        assert not is_due
        assert next_check == pytest.approx(expected_delay, abs=60)

    def test_crontab_with_start_time_inside_pinned_slot(self, app):
        """Regression for celery/django-celery-beat#1044.

        A crontab pinned to the calendar slot of a future start_time must
        wake at start_time, not at the next match (a year or more away).
        """
        test_start_time = (app.now() + timedelta(minutes=2)).replace(
            second=0, microsecond=0)
        utc_start = test_start_time.astimezone(ZoneInfo('UTC'))
        task = self.create_model(
            name='pinned-slot',
            crontab=CrontabSchedule.objects.create(
                minute=str(utc_start.minute), hour=str(utc_start.hour),
                day_of_month=str(utc_start.day),
                month_of_year=str(utc_start.month), timezone='UTC'),
            start_time=test_start_time)
        task.save()

        is_due, next_check = EntryTrackSave(task, app=app).is_due()

        assert not is_due
        expected_delay = (test_start_time - app.now()).total_seconds()
        assert next_check == pytest.approx(expected_delay, abs=60)

    @pytest.mark.django_db
    def test_crontab_due_start_time_matching_and_next_slot(self):
        utc = ZoneInfo('UTC')
        cron = CrontabSchedule.objects.create(
            minute='30', hour='10', day_of_month='27', month_of_year='5',
            timezone='UTC')

        on_slot = datetime(2026, 5, 27, 10, 30, tzinfo=utc)
        assert cron.due_start_time(on_slot, utc) == on_slot
        mid_slot = on_slot + timedelta(seconds=45)
        assert cron.due_start_time(mid_slot, utc) == mid_slot
        before_slot = on_slot - timedelta(minutes=1)
        assert cron.due_start_time(before_slot, utc) == on_slot
        after_slot = on_slot + timedelta(minutes=1)
        assert cron.due_start_time(after_slot, utc) == on_slot.replace(
            year=2027)

    @pytest.mark.django_db
    def test_crontab_due_start_time_later_in_same_hour(self):
        # Celery 5.6's remaining_delta() skips a later match in the same
        # hour; due_start_time() must not depend on that.
        utc = ZoneInfo('UTC')
        cron = CrontabSchedule.objects.create(
            minute='15,45', hour='10', timezone='UTC')
        start_time = datetime(2026, 5, 27, 10, 20, 30, tzinfo=utc)

        assert cron.due_start_time(start_time, utc) == datetime(
            2026, 5, 27, 10, 45, tzinfo=utc)

    @pytest.mark.django_db
    def test_crontab_due_start_time_uses_crontab_timezone(self):
        tokyo = ZoneInfo('Asia/Tokyo')
        cron = CrontabSchedule.objects.create(
            minute='0', hour='9', timezone='Asia/Tokyo')
        start_time = datetime(2026, 5, 27, 8, 30, tzinfo=tokyo)

        # The scheduler passes its own (here: UTC) timezone; the crontab
        # fields must still be matched in the crontab's timezone.
        due = cron.due_start_time(start_time, ZoneInfo('UTC'))

        assert due == datetime(2026, 5, 27, 9, 0, tzinfo=tokyo)

    def test_crontab_with_past_start_time_waits_for_next_slot(self, app):
        """Regression for celery/django-celery-beat#912.

        start_time < now < next crontab slot and the task never ran: beat
        must wait for the slot instead of running immediately.
        """
        now = app.now()
        crontab_time = now + timedelta(minutes=2)
        task = self.create_model_crontab(
            crontab(minute=f'{crontab_time.minute}'),
            start_time=now - timedelta(minutes=2))

        is_due, next_check = EntryTrackSave(task, app=app).is_due()

        assert not is_due
        assert next_check == pytest.approx(2 * 60, abs=60)

    def test_crontab_start_time_ignores_slots_before_task_existed(self, app):
        """A slot between start_time and the task's creation must not fire."""
        utc = ZoneInfo('UTC')
        now = app.now().astimezone(utc)
        slot = (now - timedelta(hours=1)).replace(second=0, microsecond=0)
        task = self.create_model(
            name='created-after-start',
            crontab=CrontabSchedule.objects.create(
                minute=str(slot.minute), hour=str(slot.hour),
                timezone='UTC'),
            start_time=now - timedelta(hours=3))
        task.save()

        is_due, next_check = EntryTrackSave(task, app=app).is_due()

        assert not is_due
        assert next_check > 20 * 3600

    def test_crontab_start_time_past_slot_after_creation_runs(self, app):
        """A slot missed after creation and start_time still runs once."""
        utc = ZoneInfo('UTC')
        now = app.now().astimezone(utc)
        slot = (now - timedelta(hours=1)).replace(second=0, microsecond=0)
        task = self.create_model(
            name='missed-slot',
            crontab=CrontabSchedule.objects.create(
                minute=str(slot.minute), hour=str(slot.hour),
                timezone='UTC'),
            start_time=now - timedelta(hours=3))
        task.save()
        PeriodicTask.objects.filter(pk=task.pk).update(
            date_changed=now - timedelta(hours=2))
        task.refresh_from_db()

        is_due, _ = EntryTrackSave(task, app=app).is_due()

        assert is_due

    def test_interval_with_past_start_time_runs_immediately(self, app):
        task = self.create_model_interval(
            schedule(timedelta(hours=1)),
            start_time=app.now() - timedelta(minutes=2))

        is_due, _ = EntryTrackSave(task, app=app).is_due()

        assert is_due

    def test_crontab_with_start_time_tick(self, app):
        """A crontab task with a future start_time must not block the heap.

        Until its first slot after start_time, the task is never at the top
        of the heap; ticks keep serving the other (interval) task.
        """
        PeriodicTask.objects.all().delete()
        s = self.Scheduler(app=self.app)
        assert not s._heap

        m1 = self.create_model_interval(schedule(timedelta(seconds=3)))
        m1.save()

        now = timezone.now()
        start_time = now + timedelta(seconds=5)
        # First crontab slot after start_time: the next minute boundary.
        slot = (start_time + timedelta(minutes=1)).replace(
            second=0, microsecond=0)

        m2 = self.create_model_crontab(
            crontab(minute=f'{slot.minute}'),
            start_time=start_time)
        m2.save()

        # m1 runs every 3s, so in the last 3s before the slot m2 is
        # legitimately next in the heap; stop checking well before that.
        while timezone.now() < slot - timedelta(seconds=5):
            s.tick()
            assert s._heap[0][2].name != m2.name
            time.sleep(0.05)

    @pytest.mark.django_db
    def test_crontab_exclusion_logic_basic(self):
        current_hour = datetime.now().hour
        cron_current_hour = CrontabSchedule.objects.create(
            hour=str(current_hour)
        )
        cron_plus_one = CrontabSchedule.objects.create(
            hour=str((current_hour + 1) % 24)
        )
        cron_plus_two = CrontabSchedule.objects.create(
            hour=str((current_hour + 2) % 24)
        )
        cron_minus_one = CrontabSchedule.objects.create(
            hour=str((current_hour - 1) % 24)
        )
        cron_minus_two = CrontabSchedule.objects.create(
            hour=str((current_hour - 2) % 24)
        )
        cron_outside = CrontabSchedule.objects.create(
            hour=str((current_hour + 5) % 24)
        )

        # Create a special hour 4 schedule that should always be included
        cron_hour_four = CrontabSchedule.objects.create(hour='4')

        # Create periodic tasks using these schedules
        task_current = self.create_model(
            name='task-current',
            crontab=cron_current_hour
        )
        task_current.save()

        task_plus_one = self.create_model(
            name='task-plus-one',
            crontab=cron_plus_one
        )
        task_plus_one.save()

        task_plus_two = self.create_model(
            name='task-plus-two',
            crontab=cron_plus_two
        )
        task_plus_two.save()

        task_minus_one = self.create_model(
            name='task-minus-one',
            crontab=cron_minus_one
        )
        task_minus_one.save()

        task_minus_two = self.create_model(
            name='task-minus-two',
            crontab=cron_minus_two
        )
        task_minus_two.save()

        task_outside = self.create_model(
            name='task-outside',
            crontab=cron_outside
        )
        task_outside.save()

        task_hour_four = self.create_model(
            name='task-hour-four',
            crontab=cron_hour_four
        )
        task_hour_four.save()

        # Run the scheduler's exclusion logic
        exclude_query = self.s._get_crontab_exclude_query()

        # Get excluded task IDs
        excluded_tasks = set(
            PeriodicTask.objects.filter(exclude_query).values_list(
                'id', flat=True
            )
        )

        # The test that matters is that hour 4 is always included
        assert task_hour_four.id not in excluded_tasks

        # Assert that tasks within the time window are not excluded
        for task_id in [task_current.id, task_plus_one.id, task_plus_two.id,
                        task_minus_one.id, task_minus_two.id]:
            assert task_id not in excluded_tasks

        if task_outside.crontab.hour != '4':
            assert task_outside.id in excluded_tasks

    @pytest.mark.django_db
    def test_crontab_special_hour_four(self):
        """
        Test that schedules with hour=4 are always included, regardless of
        the current time.
        """
        # Create a task with hour=4
        cron_hour_four = CrontabSchedule.objects.create(hour='4')
        task_hour_four = self.create_model(
            name='special-cleanup-task',
            crontab=cron_hour_four
        )

        # Run the scheduler's exclusion logic
        exclude_query = self.s._get_crontab_exclude_query()

        # Get excluded task IDs
        excluded_tasks = set(
            PeriodicTask.objects.filter(exclude_query).values_list(
                'id', flat=True
            )
        )

        # The hour=4 task should never be excluded
        assert task_hour_four.id not in excluded_tasks

    @pytest.mark.django_db
    @patch('django_celery_beat.schedulers.aware_now')
    def test_crontab_exclude_query_has_no_sql_cast_or_modulo(
        self, mock_aware_now
    ):
        """Regression for #1054 (Oracle) and #922 (MySQL).

        The exclude query must not cast the textual ``hour`` column or use
        SQL arithmetic: Oracle evaluates the cast on rows holding ``'*'``.
        """
        mock_aware_now.return_value = datetime(
            2023, 1, 1, 17, 0, 0, tzinfo=ZoneInfo('UTC'))
        CrontabSchedule.objects.create(hour='*', timezone='UTC')
        CrontabSchedule.objects.create(hour='*/2', timezone='Europe/Paris')
        CrontabSchedule.objects.create(hour='3', timezone='Asia/Tokyo')

        qs = PeriodicTask.objects.exclude(
            self.s._get_crontab_exclude_query())
        sql = str(qs.query).upper()
        assert 'CAST' not in sql
        assert '%' not in sql
        assert 'MOD(' not in sql

    @pytest.mark.django_db
    @patch('django_celery_beat.schedulers.aware_now')
    def test_crontab_exclude_query_wildcards_and_padded_hours(
        self, mock_aware_now
    ):
        mock_aware_now.return_value = datetime(
            2023, 1, 1, 7, 0, 0, tzinfo=ZoneInfo('UTC'))
        tasks = {}
        for name, hour in [('star', '*'), ('step', '*/3'), ('list', '6,9'),
                           ('padded-in', '07'), ('plain-in', '8'),
                           ('padded-out', '01'), ('plain-out', '15'),
                           ('cleanup', '04')]:
            tasks[name] = self.create_model(
                name=name,
                crontab=CrontabSchedule.objects.create(
                    hour=hour, minute='0', timezone='UTC'),
            )
            tasks[name].save()

        excluded = set(PeriodicTask.objects.filter(
            self.s._get_crontab_exclude_query()).values_list('name', flat=True))

        # Server hour 7: window is 5-9 plus the 4 o'clock cleanup hour.
        assert excluded & set(tasks) == {'padded-out', 'plain-out'}

    @pytest.mark.django_db
    def test_get_unique_timezone_names_has_no_duplicates(self):
        """Regression for #947: model ordering leaked into SELECT DISTINCT."""
        for hour in ('1', '2', '3'):
            CrontabSchedule.objects.create(hour=hour, timezone='UTC')
            CrontabSchedule.objects.create(hour=hour, timezone='Asia/Tokyo')

        names = [str(tz) for tz in self.s._get_unique_timezone_names()]

        assert sorted(names) == ['Asia/Tokyo', 'UTC']

    @pytest.mark.django_db
    @patch('django_celery_beat.schedulers.aware_now')
    @patch('django.utils.timezone.get_current_timezone')
    def test_crontab_timezone_conversion(self, mock_get_tz, mock_aware_now):
        # Set up mocks for server timezone and current time
        server_tz = ZoneInfo("Asia/Tokyo")

        mock_get_tz.return_value = server_tz

        # Server time is 17:00 Tokyo time
        mock_now_dt = datetime(2023, 1, 1, 17, 0, 0, tzinfo=server_tz)
        mock_aware_now.return_value = mock_now_dt

        # Create tasks with the following crontab schedules:
        # 1. UTC task at hour 8 - equivalent to 17:00 Tokyo time (current hour)
        #    - should be included
        # 2. New York task at hour 3 - equivalent to 17:00 Tokyo time
        #    (current hour) - should be included
        # 3. UTC task at hour 3 - equivalent to 12:00 Tokyo time
        #    - should be excluded (outside window)

        # Create crontab schedules in different timezones
        utc_current_hour = CrontabSchedule.objects.create(
            hour='8', timezone='UTC'
        )
        ny_current_hour = CrontabSchedule.objects.create(
            hour='3', timezone='America/New_York'
        )
        utc_outside_window = CrontabSchedule.objects.create(
            hour='3', timezone='UTC'
        )

        # Create periodic tasks using these schedules
        task_utc_current = self.create_model(
            name='utc-current-hour',
            crontab=utc_current_hour
        )
        task_utc_current.save()

        task_ny_current = self.create_model(
            name='ny-current-hour',
            crontab=ny_current_hour
        )
        task_ny_current.save()

        task_utc_outside = self.create_model(
            name='utc-outside-window',
            crontab=utc_outside_window
        )
        task_utc_outside.save()

        # Run the scheduler's exclusion logic
        exclude_query = self.s._get_crontab_exclude_query()

        # Get excluded task IDs
        excluded_tasks = set(
            PeriodicTask.objects.filter(exclude_query).values_list(
                'id', flat=True
            )
        )

        # Current hour tasks in different timezones should not be excluded
        assert task_utc_current.id not in excluded_tasks, (
            "UTC current hour task should be included"
        )
        assert task_ny_current.id not in excluded_tasks, (
            "New York current hour task should be included"
        )

        # Task outside window should be excluded
        assert task_utc_outside.id in excluded_tasks, (
            "UTC outside window task should be excluded"
        )

    @pytest.mark.django_db
    @patch('django.utils.timezone.get_current_timezone')
    @patch('django_celery_beat.schedulers.aware_now')
    def test_crontab_timezone_conversion_with_negative_offset_and_dst(
        self, mock_aware_now, mock_get_tz
    ):
        # Set up mocks for server timezone and current time
        server_tz = ZoneInfo("UTC")

        mock_get_tz.return_value = server_tz

        # Server time is 17:00 UTC in June
        mock_now_dt = datetime(2023, 6, 1, 17, 0, 0, tzinfo=server_tz)
        mock_aware_now.return_value = mock_now_dt

        # Create tasks with the following crontab schedules:
        # 1. Asia/Tokyo task at hour 2 - equivalent to 17:00 UTC (current hour)
        #    - should be included
        # 2. Europe/Paris task at hour 19 - equivalent to 17:00 UTC
        #    (current hour) - should be included
        # 3. Europe/Paris task at hour 15 - equivalent to 13:00 UTC
        #    - should be excluded (outside window)

        # Create crontab schedules in different timezones
        tokyo_current_hour = CrontabSchedule.objects.create(
            hour='2', timezone='Asia/Tokyo'
        )
        paris_current_hour = CrontabSchedule.objects.create(
            hour='19', timezone='Europe/Paris'
        )
        paris_outside_window = CrontabSchedule.objects.create(
            hour='14', timezone='Europe/Paris'
        )

        # Create periodic tasks using these schedules
        task_utc_current = self.create_model(
            name='tokyo-current-hour',
            crontab=tokyo_current_hour
        )
        task_utc_current.save()

        task_ny_current = self.create_model(
            name='paros-current-hour',
            crontab=paris_current_hour
        )
        task_ny_current.save()

        task_utc_outside = self.create_model(
            name='paris-outside-window',
            crontab=paris_outside_window
        )
        task_utc_outside.save()

        # Run the scheduler's exclusion logic
        exclude_query = self.s._get_crontab_exclude_query()

        # Get excluded task IDs
        excluded_tasks = set(
            PeriodicTask.objects.filter(exclude_query).values_list(
                'id', flat=True
            )
        )

        # Current hour tasks in different timezones should not be excluded
        assert task_utc_current.id not in excluded_tasks, (
            "Tokyo current hour task should be included"
        )
        assert task_ny_current.id not in excluded_tasks, (
            "Paris current hour task should be included"
        )

        # Task outside window should be excluded
        assert task_utc_outside.id in excluded_tasks, (
            "Paris outside window task should be excluded"
        )

    def test_scheduler_valid_hours(self):
        """Test the _get_valid_hour_formats method."""
        # Create an instance of DatabaseScheduler
        s = self.Scheduler(app=self.app)

        # Get the valid hours list
        valid_hours = s._get_valid_hour_formats()

        # Basic validations
        # 24 regular hours + 10 zero-padded hours
        assert len(valid_hours) == 34

        # Check both regular and zero-padded formats are present
        assert "0" in valid_hours
        assert "00" in valid_hours
        assert "9" in valid_hours
        assert "09" in valid_hours
        assert "23" in valid_hours

        # Verify all hours 0-23 are included
        for hour in range(24):
            assert str(hour) in valid_hours

        # Verify zero-padded hours 00-09 are included
        for hour in range(10):
            assert f"{hour:02d}" in valid_hours

        # Check for duplicates (set should have same length as list)
        assert len(set(valid_hours)) == len(valid_hours)

        # Verify all entries are valid hour representations
        for hour_str in valid_hours:
            hour_value = int(hour_str)
            assert 0 <= hour_value <= 23


@pytest.mark.django_db
class test_models(SchedulerCase):

    def test_PeriodicTask_has_enabled_index(self):
        index = next(
            index for index in PeriodicTask._meta.indexes
            if index.name == 'beat_periodic_enabled_idx'
        )

        assert index.fields == ['enabled']
        assert index.condition is None

    def test_IntervalSchedule_unicode(self):
        assert (str(IntervalSchedule(every=1, period='seconds'))
                == 'every second')
        assert (str(IntervalSchedule(every=10, period='seconds'))
                == 'every 10 seconds')

    def test_CrontabSchedule_unicode(self):
        assert str(CrontabSchedule(
            minute=3,
            hour=3,
            day_of_week=None,
        )) == '3 3 * * * (m/h/dM/MY/d) UTC'
        assert str(CrontabSchedule(
            minute=3,
            hour=3,
            day_of_week='tue',
            day_of_month='*/2',
            month_of_year='4,6',
        )) == '3 3 */2 4,6 tue (m/h/dM/MY/d) UTC'

    def test_PeriodicTask_unicode_interval(self):
        p = self.create_model_interval(schedule(timedelta(seconds=10)))
        assert str(p) == f'{p.name}: every 10 seconds'

    def test_PeriodicTask_unicode_crontab(self):
        p = self.create_model_crontab(crontab(
            hour='4, 5',
            day_of_week='4, 5',
        ))
        assert str(p) == """{}: * 4,5 * * 4,5 (m/h/dM/MY/d) UTC""".format(
            p.name
        )

    def test_PeriodicTask_unicode_solar(self):
        p = self.create_model_solar(
            solar('solar_noon', 48.06, 12.86), name='solar_event'
        )
        assert str(p) == 'solar_event: {} ({}, {})'.format(
            'Solar noon', '48.06', '12.86'
        )

    def test_PeriodicTask_unicode_clocked(self):
        time = make_aware(datetime.now())
        p = self.create_model_clocked(
            clocked(time), name='clocked_event'
        )
        assert str(p) == '{}: {}'.format(
            'clocked_event', str(time)
        )

    def test_PeriodicTask_schedule_property(self):
        p1 = self.create_model_interval(schedule(timedelta(seconds=10)))
        s1 = p1.schedule
        assert s1.run_every.total_seconds() == 10

        p2 = self.create_model_crontab(crontab(
            hour='4, 5',
            minute='10,20,30',
            day_of_month='1-7',
            month_of_year='*/3',
        ))
        s2 = p2.schedule
        assert s2.hour == {4, 5}
        assert s2.minute == {10, 20, 30}
        assert s2.day_of_week == {0, 1, 2, 3, 4, 5, 6}
        assert s2.day_of_month == {1, 2, 3, 4, 5, 6, 7}
        assert s2.month_of_year == {1, 4, 7, 10}

    def test_PeriodicTask_unicode_no_schedule(self):
        p = self.create_model()
        assert str(p) == f'{p.name}: {{no schedule}}'

    def test_CrontabSchedule_schedule(self):
        s = CrontabSchedule(
            minute='3, 7',
            hour='3, 4',
            day_of_week='*',
            day_of_month='1, 16',
            month_of_year='1, 7',
        )
        assert s.schedule.minute == {3, 7}
        assert s.schedule.hour == {3, 4}
        assert s.schedule.day_of_week == {0, 1, 2, 3, 4, 5, 6}
        assert s.schedule.day_of_month == {1, 16}
        assert s.schedule.month_of_year == {1, 7}

    def test_CrontabSchedule_long_schedule(self):
        s = CrontabSchedule(
            minute=str(list(range(60)))[1:-1],
            hour=str(list(range(24)))[1:-1],
            day_of_week=str(list(range(7)))[1:-1],
            day_of_month=str(list(range(1, 32)))[1:-1],
            month_of_year=str(list(range(1, 13)))[1:-1]
        )
        assert s.schedule.minute == set(range(60))
        assert s.schedule.hour == set(range(24))
        assert s.schedule.day_of_week == set(range(7))
        assert s.schedule.day_of_month == set(range(1, 32))
        assert s.schedule.month_of_year == set(range(1, 13))
        fields = [
            'minute', 'hour', 'day_of_week', 'day_of_month', 'month_of_year'
        ]
        for field in fields:
            str_length = len(str(getattr(s.schedule, field)))
            field_length = s._meta.get_field(field).max_length
            assert str_length <= field_length

    def test_SolarSchedule_schedule(self):
        s = SolarSchedule(event='solar_noon', latitude=48.06, longitude=12.86)
        dt = datetime(day=26, month=7, year=2050, hour=1, minute=0)
        dt_lastrun = make_aware(dt)

        assert s.schedule is not None
        isdue, nextcheck = s.schedule.is_due(dt_lastrun)
        assert isdue is False  # False means task isn't due, but keep checking.
        assert (nextcheck > 0) and (isdue is False) or \
               (nextcheck == s.max_interval) and (isdue is True)

        s2 = SolarSchedule(event='solar_noon', latitude=48.06, longitude=12.86)
        dt2 = datetime(day=26, month=7, year=2000, hour=1, minute=0)
        dt2_lastrun = make_aware(dt2)

        assert s2.schedule is not None
        isdue2, nextcheck2 = s2.schedule.is_due(dt2_lastrun)
        assert isdue2 is True  # True means task is due and should run.
        assert (nextcheck2 > 0) and (isdue2 is True) or \
               (nextcheck2 == s2.max_interval) and (isdue2 is False)

    def test_ClockedSchedule_schedule(self):
        due_datetime = make_aware(datetime(
            day=26,
            month=7,
            year=3000,
            hour=1,
            minute=0
        ))  # future time
        s = ClockedSchedule(clocked_time=due_datetime)
        dt = datetime(day=25, month=7, year=2050, hour=1, minute=0)
        dt_lastrun = make_aware(dt)

        assert s.schedule is not None
        isdue, nextcheck = s.schedule.is_due(dt_lastrun)
        # False means task isn't due, but keep checking.
        assert isdue is False
        assert (nextcheck > 0) and (isdue is False) or \
               (nextcheck == s.max_interval) and (isdue is True)

        due_datetime = make_aware(datetime.now())
        s = ClockedSchedule(clocked_time=due_datetime)
        dt2_lastrun = make_aware(datetime.now())

        assert s.schedule is not None
        isdue2, nextcheck2 = s.schedule.is_due(dt2_lastrun)
        assert isdue2 is True  # True means task is due and should run.
        assert (nextcheck2 == NEVER_CHECK_TIMEOUT) and (isdue2 is True)


@pytest.mark.django_db
class test_model_PeriodicTasks(SchedulerCase):

    def test_track_changes(self):
        assert PeriodicTasks.last_change() is None
        m1 = self.create_model_interval(schedule(timedelta(seconds=10)))
        m1.save()
        x = PeriodicTasks.last_change()
        assert x
        m1.args = '(23, 24)'
        m1.save()
        y = PeriodicTasks.last_change()
        assert y
        assert y > x


@pytest.mark.django_db
class test_modeladmin_PeriodicTaskAdmin(SchedulerCase):
    @pytest.fixture(autouse=True)
    def setup_scheduler(self, app):
        self.app = app
        self.site = AdminSite()
        self.request_factory = RequestFactory()

        interval_schedule = self.create_interval_schedule()

        entry_name, entry = self.create_conf_entry()
        self.app.conf.beat_schedule = {entry_name: entry}
        self.m1 = PeriodicTask(name=entry_name, interval=interval_schedule)
        self.m1.task = 'celery.backend_cleanup'
        self.m1.save()

        entry_name, entry = self.create_conf_entry()
        self.app.conf.beat_schedule = {entry_name: entry}
        self.m2 = PeriodicTask(name=entry_name, interval=interval_schedule)
        self.m2.task = 'celery.backend_cleanup'
        self.m2.save()

    def patch_request(self, request):
        """patch request to allow for django messages storage"""
        setattr(request, 'session', 'session')
        messages = FallbackStorage(request)
        setattr(request, '_messages', messages)
        return request

    @pytest.mark.parametrize(('disable', 'enable'), [
        ('toggle_tasks', 'toggle_tasks'),
        ('disable_tasks', 'enable_tasks'),
    ])
    def test_reenabled_task_waits_for_its_next_run(self, disable, enable):
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        request = self.patch_request(self.request_factory.get('/'))
        long_ago = timezone.now() - timedelta(days=30)
        queryset = PeriodicTask.objects.filter(id=self.m1.id)
        queryset.update(last_run_at=long_ago, date_changed=long_ago)

        getattr(ma, disable)(request, queryset)
        self.m1.refresh_from_db()
        assert self.m1.enabled is False
        assert self.m1.last_run_at is None

        # The task stayed disabled for longer than its interval.
        queryset.update(date_changed=long_ago)
        getattr(ma, enable)(request, queryset)
        self.m1.refresh_from_db()
        assert self.m1.enabled is True
        entry = schedulers.ModelEntry(self.m1, app=self.app)
        assert not entry.is_due().is_due

    def test_enabling_an_enabled_task_keeps_last_run_at(self):
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        request = self.patch_request(self.request_factory.get('/'))
        last_run_at = timezone.now() - timedelta(days=1)
        queryset = PeriodicTask.objects.filter(id=self.m1.id)
        queryset.update(last_run_at=last_run_at)

        ma.enable_tasks(request, queryset)
        self.m1.refresh_from_db()
        assert self.m1.last_run_at == last_run_at

    # don't hang if broker is down
    # https://github.com/celery/celery/issues/4627
    @pytest.mark.timeout(5)
    def test_run_task(self):
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        self.request = self.patch_request(self.request_factory.get('/'))
        ma.run_tasks(self.request, PeriodicTask.objects.filter(id=self.m1.id))
        assert len(self.request._messages._queued_messages) == 1
        queued_message = self.request._messages._queued_messages[0].message
        assert queued_message == '1 task was successfully run'

    # don't hang if broker is down
    # https://github.com/celery/celery/issues/4627
    @pytest.mark.timeout(5)
    def test_run_tasks(self):
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        self.request = self.patch_request(self.request_factory.get('/'))
        ma.run_tasks(self.request, PeriodicTask.objects.all())
        assert len(self.request._messages._queued_messages) == 1
        queued_message = self.request._messages._queued_messages[0].message
        assert queued_message == '2 tasks were successfully run'

    @pytest.mark.timeout(5)
    def test_run_task_headers(self, monkeypatch):
        def mock_apply_async(*args, **kwargs):
            self.captured_headers = kwargs.get('headers', {})

        monkeypatch.setattr('celery.app.task.Task.apply_async',
                            mock_apply_async)
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        self.request = self.patch_request(self.request_factory.get('/'))
        ma.run_tasks(self.request, PeriodicTask.objects.filter(id=self.m1.id))
        assert 'periodic_task_name' in self.captured_headers
        assert self.captured_headers['periodic_task_name'] == self.m1.name

    def _run_m1_capturing(self, monkeypatch):
        calls = []
        monkeypatch.setattr('celery.app.task.Task.apply_async',
                            lambda *args, **kwargs: calls.append(kwargs))
        ma = PeriodicTaskAdmin(PeriodicTask, self.site)
        self.request = self.patch_request(self.request_factory.get('/'))
        ma.run_tasks(self.request, PeriodicTask.objects.filter(id=self.m1.id))
        return calls

    @pytest.mark.timeout(5)
    def test_run_task_applies_execution_options(self, monkeypatch):
        """Regression for celery/django-celery-beat#803."""
        self.m1.queue = 'q1'
        self.m1.exchange = 'ex1'
        self.m1.routing_key = 'rk1'
        self.m1.priority = 7
        self.m1.expire_seconds = 30
        self.m1.headers = '{"tenant": "acme"}'
        self.m1.save()

        calls = self._run_m1_capturing(monkeypatch)

        assert len(calls) == 1
        sent = calls[0]
        assert sent['queue'] == 'q1'
        assert sent['exchange'] == 'ex1'
        assert sent['routing_key'] == 'rk1'
        assert sent['priority'] == 7
        assert sent['expires'] == 30
        assert sent['headers'] == {
            'tenant': 'acme', 'periodic_task_name': self.m1.name}

    @pytest.mark.timeout(5)
    def test_run_task_matches_beat_options(self, monkeypatch):
        self.m1.queue = 'q1'
        self.m1.priority = 3
        self.m1.expires = timezone.now() + timedelta(hours=1)
        self.m1.headers = '{"a": 1}'
        self.m1.save()

        calls = self._run_m1_capturing(monkeypatch)
        entry = EntryTrackSave(self.m1, app=self.app)

        sent = dict(calls[0])
        sent.pop('args'), sent.pop('kwargs')
        assert sent == entry.options

    @pytest.mark.timeout(5)
    def test_run_task_skips_blank_and_past_options(self, monkeypatch):
        self.m1.queue = ''
        self.m1.expires = timezone.now() - timedelta(minutes=1)
        self.m1.save()

        calls = self._run_m1_capturing(monkeypatch)

        assert 'queue' not in calls[0]
        assert 'expires' not in calls[0]

    @pytest.mark.timeout(5)
    def test_run_task_invalid_headers(self, monkeypatch):
        self.m1.headers = '["not", "a", "dict"]'
        self.m1.save()

        calls = self._run_m1_capturing(monkeypatch)

        assert calls == []
        queued = self.request._messages._queued_messages
        assert len(queued) == 1
        assert 'invalid headers' in str(queued[0].message)


@pytest.mark.django_db
class test_timezone_offset_handling:
    def setup_method(self):
        self.app = patch("django_celery_beat.schedulers.current_app").start()

    def teardown_method(self):
        patch.stopall()

    @patch("django_celery_beat.schedulers.aware_now")
    def test_server_timezone_handling_with_zoneinfo(self, mock_aware_now):
        """Test handling when server timezone
        is already a ZoneInfo instance."""

        # Create a mock scheduler with only the methods we need to test
        class MockScheduler:
            _get_timezone_offset = (
                schedulers.DatabaseScheduler._get_timezone_offset
            )

        s = MockScheduler()

        tokyo_tz = ZoneInfo("Asia/Tokyo")
        mock_now = datetime(2023, 1, 1, 12, 0, 0, tzinfo=tokyo_tz)
        mock_aware_now.return_value = mock_now

        # Test with a different timezone
        new_york_tz = "America/New_York"
        offset = s._get_timezone_offset(new_york_tz)  # Pass self explicitly

        # Tokyo is UTC+9, New York is UTC-5, so difference should be 14 hours
        assert offset == 14
        assert mock_aware_now.called

    @patch("django_celery_beat.schedulers.aware_now")
    def test_timezone_offset_with_zoneinfo_object_param(self, mock_aware_now):
        """Test handling when timezone_name parameter is a ZoneInfo object."""

        class MockScheduler:
            _get_timezone_offset = (
                schedulers.DatabaseScheduler._get_timezone_offset
            )

        s = MockScheduler()

        tokyo_tz = ZoneInfo("Asia/Tokyo")
        mock_now = datetime(2023, 1, 1, 12, 0, 0, tzinfo=tokyo_tz)
        mock_aware_now.return_value = mock_now

        # Test with a ZoneInfo object as parameter
        new_york_tz = ZoneInfo("America/New_York")
        offset = s._get_timezone_offset(new_york_tz)  # Pass self explicitly

        # Tokyo is UTC+9, New York is UTC-5, so difference should be 14 hours
        assert offset == 14
