"""PeriodicTasks marker is written after COMMIT (#1000)."""
from datetime import timedelta

import pytest
from django.db import connection, transaction
from django.utils import timezone

from django_celery_beat.models import (IntervalSchedule, PeriodicTask,
                                       PeriodicTasks)

pytestmark = [pytest.mark.real_on_commit,
              pytest.mark.django_db(transaction=True)]


def _old_marker():
    old = timezone.now() - timedelta(days=1)
    PeriodicTasks.objects.update_or_create(
        ident=1, defaults={'last_update': old})
    return old


def _create_task(name):
    interval, _ = IntervalSchedule.objects.get_or_create(
        every=10, period=IntervalSchedule.SECONDS)
    return PeriodicTask.objects.create(name=name, task='t.x',
                                       interval=interval)


def test_marker_written_after_commit_not_inside_transaction():
    old = _old_marker()
    with transaction.atomic():
        _create_task('a')
        assert PeriodicTasks.last_change() == old
    assert PeriodicTasks.last_change() > old


def test_marker_not_written_on_rollback():
    old = _old_marker()

    class RollbackError(Exception):
        pass

    def create_and_fail():
        with transaction.atomic():
            _create_task('a')
            raise RollbackError

    with pytest.raises(RollbackError):
        create_and_fail()
    assert PeriodicTasks.last_change() == old


def test_marker_scheduled_once_per_transaction():
    _old_marker()
    with transaction.atomic():
        for i in range(5):
            _create_task(f'task-{i}')
        markers = [item for item in connection.run_on_commit
                   if getattr(item[1], '_beat_marker', False)]
        assert len(markers) == 1


def test_marker_written_immediately_in_autocommit():
    old = _old_marker()
    _create_task('a')
    assert PeriodicTasks.last_change() > old


def test_marker_row_created_when_missing():
    PeriodicTasks.objects.all().delete()
    PeriodicTasks.update_changed()
    assert PeriodicTasks.last_change() is not None


def test_savepoint_rollback_keeps_outer_change():
    old = _old_marker()
    with transaction.atomic():
        _create_task('outer')
        try:
            with transaction.atomic():
                _create_task('inner')
                raise ValueError
        except ValueError:
            pass
    assert PeriodicTasks.last_change() > old
    assert list(PeriodicTask.objects.filter(name__in=['outer', 'inner'])
                .values_list('name', flat=True)) == ['outer']
