"""Merge duplicate ClockedSchedule rows before adding a unique constraint.

For every clocked_time that occurs more than once, the row with the lowest
id is kept, periodic tasks pointing at the other rows are moved to it, and
the other rows are deleted (celery/django-celery-beat#980).
"""
from django.db import migrations
from django.db.models import Count, Min


def merge_duplicate_clocked_schedules(apps, schema_editor):
    ClockedSchedule = apps.get_model('django_celery_beat', 'ClockedSchedule')
    PeriodicTask = apps.get_model('django_celery_beat', 'PeriodicTask')
    db = schema_editor.connection.alias

    duplicates = (
        ClockedSchedule.objects.using(db)
        .order_by()
        .values('clocked_time')
        .annotate(keep_id=Min('id'), rows=Count('id'))
        .filter(rows__gt=1)
    )
    for dup in duplicates:
        others = ClockedSchedule.objects.using(db).filter(
            clocked_time=dup['clocked_time'],
        ).exclude(id=dup['keep_id'])
        other_ids = list(others.values_list('id', flat=True))
        PeriodicTask.objects.using(db).filter(
            clocked_id__in=other_ids,
        ).update(clocked_id=dup['keep_id'])
        ClockedSchedule.objects.using(db).filter(id__in=other_ids).delete()


class Migration(migrations.Migration):

    dependencies = [
        ('django_celery_beat', '0021_crontabschedule_day_of_week_helptext'),
    ]

    operations = [
        migrations.RunPython(
            merge_duplicate_clocked_schedules,
            migrations.RunPython.noop,
        ),
    ]
