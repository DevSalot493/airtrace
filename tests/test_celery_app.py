import pytest

from aqm.jobs.celery_app import (
    app,
    enqueue_poll_task,
    enqueue_recent_task,
    rebuild_rollups_task,
    reconcile_recent_task,
)


@pytest.mark.parametrize(
    "entry_name, task_name",
    [
        ("enqueue-recent-archive-days", "aqm.enqueue_recent"),
        ("poll-latest-readings", "aqm.enqueue_poll"),
        ("reconcile-recent-archive", "aqm.reconcile_recent"),
        ("rebuild-dirty-rollups", "aqm.rebuild_rollups"),
    ],
)
def test_beat_schedule_points_at_registered_task(entry_name: str, task_name: str) -> None:
    entry = app.conf.beat_schedule[entry_name]
    assert entry["task"] == task_name
    assert task_name in app.tasks
    assert entry["schedule"] > 0


def test_task_objects_carry_their_names() -> None:
    assert enqueue_recent_task.name == "aqm.enqueue_recent"
    assert enqueue_poll_task.name == "aqm.enqueue_poll"
    assert reconcile_recent_task.name == "aqm.reconcile_recent"
    assert rebuild_rollups_task.name == "aqm.rebuild_rollups"
