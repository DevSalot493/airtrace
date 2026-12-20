from aqm.jobs.celery_app import app, enqueue_recent_task


def test_beat_schedule_points_at_registered_task() -> None:
    entry = app.conf.beat_schedule["enqueue-recent-archive-days"]
    assert entry["task"] == "aqm.enqueue_recent"
    assert entry["task"] in app.tasks
    assert entry["schedule"] > 0
    assert enqueue_recent_task.name == "aqm.enqueue_recent"
