=====================================================================
 Celery Pulse — Database-backed Periodic Tasks for Django
=====================================================================

**Celery Pulse** is a community-maintained, drop-in compatible fork of
`django-celery-beat <https://github.com/celery/django-celery-beat>`_.

It started because ``django-celery-beat`` 2.9.0 (the latest release on PyPI)
pins ``Django<6.1`` (`celery/django-celery-beat#1079
<https://github.com/celery/django-celery-beat/issues/1079>`_). Since then it
also ships fixes for long-standing scheduler bugs, each with regression tests.

|pypi| |downloads| |build-status|

.. |pypi| image:: https://img.shields.io/pypi/v/django-celery-pulse.svg
    :alt: PyPI version
    :target: https://pypi.org/project/django-celery-pulse/

.. |downloads| image:: https://img.shields.io/pypi/dm/django-celery-pulse.svg
    :alt: Monthly downloads
    :target: https://pypistats.org/packages/django-celery-pulse

What you get over django-celery-beat 2.9.0
==========================================

* **Django 6.1** support (Django 5.2 LTS, 6.0, 6.1; Python 3.10+).
* **No lock timeouts under concurrency:** the change marker is written once
  per transaction after COMMIT instead of ``SELECT ... FOR UPDATE`` on a
  single shared row (django-celery-beat #1000). *2.12.0*
* **Beat survives a lost database connection** instead of exiting: it keeps
  the loaded schedule and retries (#943). *2.15.0*
* **Deleted tasks stay deleted:** beat no longer recreates a task removed
  while it saves the run state. *2.15.0*
* **Impossible crontabs** such as 31 February are rejected and no longer stop
  beat (#748). *2.15.0*
* **``USE_TZ = False`` works:** beat saves its state, and ``start_time``,
  ``expires`` and clocked tasks use the right time (#951, #924). *2.16.0*
* **One-off tasks are not sent twice** when beat is killed after sending them.
  *2.16.0*
* **Re-enabled tasks wait for their next run** instead of starting at once.
  *2.16.0*
* **Fewer queries on a busy beat:** it looks for schedule changes at most once
  per second, see `How often beat looks for changes`_ (#909). *2.16.0*
* **Optional cleanup:** beat can disable tasks that were removed from
  ``CELERY_BEAT_SCHEDULE``. *2.16.0*
* **Beat starts on Oracle and MySQL** again: the crontab exclude query no
  longer casts the ``hour`` column or uses SQL ``%`` (#1054, #922). *2.11.0*
* **Crontab tasks with a ``start_time`` run on time:** no more runs up to
  5 minutes late (#1044, a 2.8.0 regression) or before their first slot
  (#912). *2.11.0, 2.14.0*
* **``CELERY_BEAT_SCHEDULE`` options are kept**, e.g. ``MessageGroupId`` for
  SQS FIFO queues (#954). *2.14.0*
* **Unique ``ClockedSchedule``:** concurrent ``get_or_create()`` no longer
  creates duplicates; existing duplicates are merged on migrate (#980).
  *2.12.0*
* **Admin "Run selected tasks"** sends the same options as beat: priority,
  expiry, routing, headers (#803). *2.11.0*
* ``day_of_week`` only accepts values Celery can schedule (0-6); ``7`` was
  accepted but never ran (#892). *2.12.0*

Full list: `Changelog <https://github.com/fulgerulnegru/django-celery-pulse/blob/main/Changelog>`_.

Drop-in compatibility
=====================

* The Python package is still ``django_celery_beat`` — **no code changes needed**.
* Same Django app label, same models, same migrations, same database tables.
* ``CELERY_BEAT_SCHEDULER = 'django_celery_beat.schedulers:DatabaseScheduler'``
  and ``celery beat -S django`` keep working unchanged.

Migrating from django-celery-beat
=================================

Both distributions install the same ``django_celery_beat`` package, so only
one of them may be installed at a time::

    pip uninstall -y django-celery-beat
    pip install django-celery-pulse

Then run ``python manage.py migrate``. Celery Pulse adds migrations
``0020``-``0024`` on top of django-celery-beat 2.9.0's ``0019`` (an index, a
help-text change, merging duplicate ``ClockedSchedule`` rows, a unique
constraint and a column that marks tasks from ``CELERY_BEAT_SCHEDULE``).

With ``uv``, replace the dependency in ``pyproject.toml``::

    dependencies = [
        "django-celery-pulse>=2.14.0",
    ]

.. note::
   If another package in your environment depends on ``django-celery-beat``,
   pip/uv will try to install it alongside Celery Pulse. In that case use an
   override, e.g. ``[tool.uv] override-dependencies`` or install with
   ``pip install --no-deps``.

Switching back to django-celery-beat
------------------------------------

Unapply the extra migrations first, then swap the packages::

    python manage.py migrate django_celery_beat 0019
    pip uninstall -y django-celery-pulse
    pip install django-celery-beat

Merged duplicate ``ClockedSchedule`` rows stay merged (the data migration is
not reversed); everything else returns to the upstream schema.

Tested matrix
=============

* Django 5.2, 6.0, 6.1
* Celery 5.6.x and 5.7.x
* Python 3.10 – 3.15 (see ``tox.ini`` / CI)

Maintenance
===========

Celery Pulse is maintained by `@fulgerulnegru <https://github.com/fulgerulnegru>`_.

* Bug reports and pull requests: https://github.com/fulgerulnegru/django-celery-pulse/issues
* Compatibility fixes for new Django / Celery / Python releases are the top
  priority — the goal is to ship support shortly after each stable release.
* Relevant fixes merged upstream are pulled in regularly.
* Please report Celery Pulse problems here, not on the django-celery-beat
  tracker.

Celery Pulse is distributed under the same BSD 3-Clause license as
``django-celery-beat``; all credit for the original work goes to its authors
(Ask Solem, Asif Saif Uddin and contributors).


|build-status| |coverage| |license| |pyversion| |pyimp|

:Version: 2.16.0
:Web: http://django-celery-beat.readthedocs.io/
:Source: https://github.com/fulgerulnegru/django-celery-pulse
:Download: https://pypi.org/project/django-celery-pulse/
:Source (upstream): http://github.com/celery/django-celery-beat
:DeepWiki: |deepwiki|
:Keywords: django, celery, beat, periodic task, cron, scheduling

About
=====

This extension enables you to store the periodic task schedule in the
database.

The periodic tasks can be managed from the Django Admin interface, where you
can create, edit and delete periodic tasks and how often they should run.

Using the Extension
===================

Usage and installation instructions for this extension are available
from the `Celery documentation`_.

.. _`Celery documentation`:
    http://docs.celeryproject.org/en/latest/userguide/periodic-tasks.html#using-custom-scheduler-classes

Important Warning about Time Zones
==================================

.. warning::
   If you change the Django ``TIME_ZONE`` setting your periodic task schedule
   will still be based on the old timezone.

   To fix that you would have to reset the "last run time" for each periodic task:

.. code-block:: Python

        >>> from django_celery_beat.models import PeriodicTask, PeriodicTasks
        >>> PeriodicTask.objects.all().update(last_run_at=None)
        >>> PeriodicTasks.update_changed()



.. note::
   This will reset the state as if the periodic tasks have never run before.


Models
======

- ``django_celery_beat.models.PeriodicTask``

This model defines a single periodic task to be run.

It must be associated with a schedule, which defines how often the task should
run.

- ``django_celery_beat.models.IntervalSchedule``

A schedule that runs at a specific interval (e.g. every 5 seconds).

- ``django_celery_beat.models.CrontabSchedule``

A schedule with fields like entries in cron:
``minute hour day-of-week day_of_month month_of_year``.

- ``django_celery_beat.models.PeriodicTasks``

This model is only used as an index to keep track of when the schedule has
changed.

Whenever you update a ``PeriodicTask`` a counter in this table is also
incremented, which tells the ``celery beat`` service to reload the schedule
from the database.

If you update periodic tasks in bulk, you will need to update the counter
manually:

.. code-block:: Python

        >>> from django_celery_beat.models import PeriodicTasks
        >>> PeriodicTasks.update_changed()

Example creating interval-based periodic task
---------------------------------------------

To create a periodic task executing at an interval you must first
create the interval object:

.. code-block:: Python

        >>> from django_celery_beat.models import PeriodicTask, IntervalSchedule

        # executes every 10 seconds.
        >>> schedule, created = IntervalSchedule.objects.get_or_create(
        ...     every=10,
        ...     period=IntervalSchedule.SECONDS,
        ... )

That's all the fields you need: a period type and the frequency.

You can choose between a specific set of periods:


- ``IntervalSchedule.DAYS``
- ``IntervalSchedule.HOURS``
- ``IntervalSchedule.MINUTES``
- ``IntervalSchedule.SECONDS``
- ``IntervalSchedule.MICROSECONDS``

.. note::
    If you have multiple periodic tasks executing every 10 seconds,
    then they should all point to the same schedule object.

There's also a "choices tuple" available should you need to present this
to the user:


.. code-block:: Python

        >>> IntervalSchedule.PERIOD_CHOICES


Now that we have defined the schedule object, we can create the periodic task
entry:

.. code-block:: Python

        >>> PeriodicTask.objects.create(
        ...     interval=schedule,                  # we created this above.
        ...     name='Importing contacts',          # simply describes this periodic task.
        ...     task='proj.tasks.import_contacts',  # name of task.
        ... )


Note that this is a very basic example, you can also specify the arguments
and keyword arguments used to execute the task, the ``queue`` to send it
to[*], and set an expiry time.

Here's an example specifying the arguments, note how JSON serialization is
required:

.. code-block:: Python

        >>> import json
        >>> from datetime import datetime, timedelta

        >>> PeriodicTask.objects.create(
        ...     interval=schedule,                  # we created this above.
        ...     name='Importing contacts',          # simply describes this periodic task.
        ...     task='proj.tasks.import_contacts',  # name of task.
        ...     args=json.dumps(['arg1', 'arg2']),
        ...     kwargs=json.dumps({
        ...        'be_careful': True,
        ...     }),
        ...     expires=datetime.utcnow() + timedelta(seconds=30)
        ... )


.. [*] you can also use low-level AMQP routing using the ``exchange`` and
       ``routing_key`` fields.

Example creating crontab-based periodic task
--------------------------------------------

A crontab schedule has the fields: ``minute``, ``hour``, ``day_of_week``,
``day_of_month`` and ``month_of_year``, so if you want the equivalent
of a ``30 * * * *`` (execute 30 minutes past every hour) crontab entry you specify:

.. code-block:: Python

        >>> from django_celery_beat.models import CrontabSchedule, PeriodicTask
        >>> schedule, _ = CrontabSchedule.objects.get_or_create(
        ...     minute='30',
        ...     hour='*',
        ...     day_of_week='*',
        ...     day_of_month='*',
        ...     month_of_year='*',
        ...     timezone=zoneinfo.ZoneInfo('Canada/Pacific')
        ... )

The crontab schedule is linked to a specific timezone using the 'timezone' input parameter.

Then to create a periodic task using this schedule, use the same approach as
the interval-based periodic task earlier in this document, but instead
of ``interval=schedule``, specify ``crontab=schedule``:

.. code-block:: Python

        >>> PeriodicTask.objects.create(
        ...     crontab=schedule,
        ...     name='Importing contacts',
        ...     task='proj.tasks.import_contacts',
        ... )

Temporarily disable a periodic task
-----------------------------------

You can use the ``enabled`` flag to temporarily disable a periodic task:

.. code-block:: Python

        >>> periodic_task.enabled = False
        >>> periodic_task.save()


Example running periodic tasks
-----------------------------------

The periodic tasks still need 'workers' to execute them.
So make sure the default **Celery** package is installed.
(If not installed, please follow the installation instructions
here: https://github.com/celery/celery)

Both the worker and beat services need to be running at the same time.

1. Start a Celery worker service (specify your Django project name)::

   $ celery -A [project-name] worker --loglevel=info


2. As a separate process, start the beat service (specify the Django scheduler)::

    $ celery -A [project-name] beat -l info --scheduler django_celery_beat.schedulers:DatabaseScheduler

   **OR** you can use the -S (scheduler flag), for more options see ``celery beat --help``)::

    $ celery -A [project-name] beat -l info -S django

   Also, as an alternative, you can run the two steps above (worker and beat services)
   with only one command (recommended for **development environment only**)::

    $ celery -A [project-name] worker --beat --scheduler django --loglevel=info


3. Now you can add and manage your periodic tasks from the Django Admin interface.




Installation
============

You can install django-celery-beat either via the Python Package Index (PyPI)
or from source.

To install using ``pip``:

.. code-block:: bash

        $ pip install --upgrade django-celery-beat

Downloading and installing from source
--------------------------------------

Download the latest version of django-celery-beat from
http://pypi.python.org/pypi/django-celery-beat

You can install it by doing the following :

.. code-block:: bash

        $ python3 -m venv .venv
        $ source .venv/bin/activate
        $ pip install --upgrade build pip
        $ tar xvfz django-celery-beat-0.0.0.tar.gz
        $ cd django-celery-beat-0.0.0
        $ python -m build
        $ pip install --upgrade .

After installation, add ``django_celery_beat`` to Django's settings module:


.. code-block:: Python

        INSTALLED_APPS = [
            ...,
            'django_celery_beat',
        ]


Run the ``django_celery_beat`` migrations using:

.. code-block:: bash

        $ python manage.py migrate django_celery_beat


Using the development version
-----------------------------

With pip
~~~~~~~~

You can install the latest main version of django-celery-beat using the following
pip command:

.. code-block:: bash

        $ pip install git+https://github.com/celery/django-celery-beat#egg=django-celery-beat


Developing django-celery-beat
-----------------------------

To spin up a local development copy of django-celery-beat with Django admin at http://127.0.0.1:58000/admin/ run:

.. code-block:: bash

        $ docker-compose up --build

Log-in as user ``admin`` with password ``admin``.


Tasks removed from ``CELERY_BEAT_SCHEDULE``
-------------------------------------------

Beat copies the tasks in ``CELERY_BEAT_SCHEDULE`` to the database. By default a
task stays there, enabled, after you remove it from the settings. Set
``DJANGO_CELERY_BEAT_DISABLE_REMOVED_TASKS = True`` to have beat disable such
tasks when it starts.

Only tasks that came from the settings are disabled, never the ones you created
in the admin. A task is enabled again when you put it back in the settings. Do
not use this option if several projects with different settings share the same
database.


TZ Awareness:
-------------

If you have a project that is time zone naive, you can set ``DJANGO_CELERY_BEAT_TZ_AWARE=False`` in your settings file.


How often beat looks for changes
--------------------------------

Beat asks the database whether the schedule changed at most once per second.
Set ``DJANGO_CELERY_BEAT_SCHEDULE_CHECK_INTERVAL`` to another number of seconds
to change that. A higher value means fewer queries on a beat that sends many
tasks, but a change in the admin takes up to that long to be noticed. ``0``
checks on every tick.


.. |build-status| image:: https://github.com/fulgerulnegru/django-celery-pulse/actions/workflows/test.yml/badge.svg
    :alt: Build status
    :target: https://github.com/fulgerulnegru/django-celery-pulse/actions/workflows/test.yml

.. |coverage| image:: https://codecov.io/github/fulgerulnegru/django-celery-pulse/coverage.svg?branch=main
    :target: https://codecov.io/github/fulgerulnegru/django-celery-pulse?branch=main

.. |license| image:: https://img.shields.io/pypi/l/django-celery-pulse.svg#foo
    :alt: BSD License
    :target: https://opensource.org/licenses/BSD-3-Clause

.. |pyversion| image:: https://img.shields.io/pypi/pyversions/django-celery-pulse.svg#foo
    :alt: Supported Python versions.
    :target: https://pypi.org/project/django-celery-pulse/

.. |pyimp| image:: https://img.shields.io/pypi/implementation/django-celery-pulse.svg#foo
    :alt: Support Python implementations.
    :target: https://pypi.org/project/django-celery-pulse/

.. |deepwiki| image:: https://devin.ai/assets/deepwiki-badge.png
    :alt: Ask http://DeepWiki.com
    :target: https://deepwiki.com/celery/django-celery-beat
    :width: 125px

django-celery-beat as part of the Tidelift Subscription
-------------------------------------------------------

The maintainers of django-celery-beat and thousands of other packages are working with Tidelift to deliver commercial support and maintenance for the open source dependencies you use to build your applications. Save time, reduce risk, and improve code health, while paying the maintainers of the exact dependencies you use. `Learn more`_.

.. _Learn more: https://tidelift.com/subscription/pkg/pypi-django-celery-beat?utm_source=pypi-django-celery-beat&utm_medium=referral&utm_campaign=readme&utm_term=repo
