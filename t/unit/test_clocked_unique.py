"""Tests for unique ClockedSchedule.clocked_time (celery/django-celery-beat#980)."""
from datetime import datetime, timedelta, timezone as dt_timezone

import pytest
from django.db import IntegrityError, connection, transaction
from django.db.migrations.executor import MigrationExecutor
from django.forms import modelform_factory

from django_celery_beat.models import ClockedSchedule, PeriodicTask

APP = 'django_celery_beat'
BEFORE = (APP, '0021_crontabschedule_day_of_week_helptext')
AFTER = (APP, '0023_clockedschedule_unique_time')

T1 = datetime(2030, 1, 1, 12, 0, tzinfo=dt_timezone.utc)
T2 = T1 + timedelta(hours=1)


@pytest.mark.django_db
def test_duplicate_clocked_time_is_rejected():
    ClockedSchedule.objects.create(clocked_time=T1)
    with pytest.raises(IntegrityError), transaction.atomic():
        ClockedSchedule.objects.create(clocked_time=T1)


@pytest.mark.django_db
def test_get_or_create_returns_existing_row():
    first, created = ClockedSchedule.objects.get_or_create(clocked_time=T1)
    again, created_again = ClockedSchedule.objects.get_or_create(
        clocked_time=T1)
    assert created
    assert not created_again
    assert again.pk == first.pk
    assert ClockedSchedule.objects.filter(clocked_time=T1).count() == 1


@pytest.mark.django_db
def test_admin_form_reports_duplicate():
    ClockedSchedule.objects.create(clocked_time=T1)
    form_class = modelform_factory(ClockedSchedule, fields=['clocked_time'])
    form = form_class(data={'clocked_time': T1.strftime('%Y-%m-%d %H:%M:%S')})
    assert not form.is_valid()


@pytest.mark.django_db(transaction=True)
def test_migration_merges_existing_duplicates():
    executor = MigrationExecutor(connection)
    executor.migrate([BEFORE])
    old_apps = executor.loader.project_state([BEFORE]).apps
    Clocked = old_apps.get_model(APP, 'ClockedSchedule')
    Task = old_apps.get_model(APP, 'PeriodicTask')

    keep = Clocked.objects.create(clocked_time=T1)
    dup_a = Clocked.objects.create(clocked_time=T1)
    dup_b = Clocked.objects.create(clocked_time=T1)
    single = Clocked.objects.create(clocked_time=T2)
    for name, clocked in [('a', keep), ('b', dup_a), ('c', dup_b),
                          ('d', single)]:
        Task.objects.create(name=name, task='t.' + name, clocked=clocked,
                            one_off=True)

    executor = MigrationExecutor(connection)
    executor.loader.build_graph()
    executor.migrate([AFTER])

    assert list(ClockedSchedule.objects.order_by('id').values_list(
        'id', flat=True)) == [keep.id, single.id]
    tasks = dict(PeriodicTask.objects.values_list('name', 'clocked_id'))
    assert tasks == {'a': keep.id, 'b': keep.id, 'c': keep.id,
                     'd': single.id}

    # Back to the latest state for the rest of the suite.
    executor = MigrationExecutor(connection)
    executor.loader.build_graph()
    executor.migrate(executor.loader.graph.leaf_nodes(APP))
