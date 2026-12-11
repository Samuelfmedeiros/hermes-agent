from __future__ import annotations

import concurrent.futures
import threading

from cron import scheduler as sched


def test_cancel_before_worker_start_releases_claim(monkeypatch, tmp_path):
    """A queued submission is cancelled without starting and its dedup claim is released."""
    from gateway.run_shutdown import GatewayShutdownMixin

    created = []
    running_started = threading.Event()
    release_running = threading.Event()
    queued_started = threading.Event()
    monkeypatch.setattr(sched, "_get_hermes_home", lambda: tmp_path)

    def create_execution(job_id, *, source, scheduled_instant=None):
        created.append(job_id)
        return {"id": f"execution-{job_id}"}

    def process_job(job):
        if job["id"] == "running":
            running_started.set()
            assert release_running.wait(timeout=10)
        else:
            queued_started.set()
        return True

    monkeypatch.setattr(sched, "create_execution", create_execution)
    monkeypatch.setattr(sched, "note_cron_execution", lambda _job: None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        running_future = sched._submit_with_guard({"id": "running"}, pool, process_job)
        queued_future = sched._submit_with_guard({"id": "queued"}, pool, process_job)
        assert running_future is not None and queued_future is not None
        assert running_started.wait(timeout=2)
        assert not queued_started.is_set()
        assert GatewayShutdownMixin._cancel_queued_cron_jobs() == ["queued"]
        assert queued_future.cancelled()
        release_running.set()
        assert running_future.result(timeout=10) is True

    assert not queued_started.is_set()
    assert created == ["running"]
    assert sched.get_running_job_ids() == frozenset()


def test_host_parallel_limit_shared_across_profiles(monkeypatch, tmp_path):
    """Two heavy jobs hold the host slots even when they belong to other profiles."""
    monkeypatch.setenv("HERMES_CRON_HOST_MAX_PARALLEL", "2")
    created = []
    started = []
    first_started = threading.Event()
    second_started = threading.Event()
    third_started = threading.Event()
    release_first = threading.Event()
    release_second = threading.Event()
    current_home = tmp_path / "profile-a"
    monkeypatch.setattr(sched, "_get_hermes_home", lambda: current_home)

    def create_execution(job_id, *, source, scheduled_instant=None):
        created.append(job_id)
        return {"id": f"execution-{job_id}"}

    def process_job(job):
        started.append(job["id"])
        if job["id"] == "first":
            first_started.set()
            assert release_first.wait(timeout=10)
        elif job["id"] == "second":
            second_started.set()
            assert release_second.wait(timeout=10)
        else:
            third_started.set()
        return True

    monkeypatch.setattr(sched, "create_execution", create_execution)
    monkeypatch.setattr(sched, "note_cron_execution", lambda _job: None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        first_future = sched._submit_with_guard({"id": "first"}, pool, process_job)
        current_home = tmp_path / "profile-b"
        second_future = sched._submit_with_guard({"id": "second"}, pool, process_job)
        third_future = sched._submit_with_guard({"id": "third"}, pool, process_job)
        assert first_future is not None and second_future is not None and third_future is not None
        assert first_started.wait(timeout=2) and second_started.wait(timeout=2)
        try:
            assert not third_started.is_set()
            assert created == ["first", "second"]
            assert sched.get_running_job_ids() == frozenset({"first", "second"})
            release_first.set()
            assert third_started.wait(timeout=2)
        finally:
            release_second.set()
        assert first_future.result(timeout=10) is True
        assert second_future.result(timeout=10) is True
        assert third_future.result(timeout=10) is True

    assert started == ["first", "second", "third"]
    assert created == ["first", "second", "third"]
    assert sched.get_running_job_ids() == frozenset()


def test_shutdown_cancels_worker_waiting_for_host_slot(monkeypatch, tmp_path):
    """A RUNNING waiter must never start after its cancellation is requested."""
    from gateway.run_shutdown import GatewayShutdownMixin

    monkeypatch.setenv("HERMES_CRON_HOST_MAX_PARALLEL", "2")
    created = []
    first_started = threading.Event()
    second_started = threading.Event()
    third_started = threading.Event()
    release_first = threading.Event()
    release_second = threading.Event()
    current_home = tmp_path / "profile-a"
    monkeypatch.setattr(sched, "_get_hermes_home", lambda: current_home)

    def create_execution(job_id, *, source, scheduled_instant=None):
        created.append(job_id)
        return {"id": f"execution-{job_id}"}

    def process_job(job):
        if job["id"] == "first":
            first_started.set()
            assert release_first.wait(timeout=10)
        elif job["id"] == "second":
            second_started.set()
            assert release_second.wait(timeout=10)
        else:
            third_started.set()
        return True

    monkeypatch.setattr(sched, "create_execution", create_execution)
    monkeypatch.setattr(sched, "note_cron_execution", lambda _job: None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        first_future = sched._submit_with_guard({"id": "first"}, pool, process_job)
        current_home = tmp_path / "profile-b"
        second_future = sched._submit_with_guard({"id": "second"}, pool, process_job)
        third_future = sched._submit_with_guard({"id": "third"}, pool, process_job)
        assert first_future is not None and second_future is not None and third_future is not None
        assert first_started.wait(timeout=2) and second_started.wait(timeout=2)
        try:
            assert third_future.running()
            assert not third_started.is_set()
            assert GatewayShutdownMixin._cancel_queued_cron_jobs() == ["third"]
            release_first.set()
            release_second.set()
            assert third_future.result(timeout=2) is None
        finally:
            release_first.set()
            release_second.set()
        assert first_future.result(timeout=10) is True
        assert second_future.result(timeout=10) is True

    assert not third_started.is_set()
    assert created == ["first", "second"]
    assert not sched.is_job_running("third", home=current_home)
    assert sched.get_running_job_ids() == frozenset()


def test_started_wins_race_with_cancellation_snapshot(monkeypatch, tmp_path):
    """A job started after the snapshot is not cancelled nor loses its dedup."""
    from gateway.run_shutdown import GatewayShutdownMixin

    monkeypatch.setenv("HERMES_CRON_HOST_MAX_PARALLEL", "2")
    created = []
    first_started = threading.Event()
    second_started = threading.Event()
    third_started = threading.Event()
    release_first = threading.Event()
    release_second = threading.Event()
    release_third = threading.Event()
    snapshot = threading.Event()
    continue_cancel = threading.Event()
    current_home = tmp_path / "profile-a"
    monkeypatch.setattr(sched, "_get_hermes_home", lambda: current_home)

    def create_execution(job_id, *, source, scheduled_instant=None):
        created.append(job_id)
        return {"id": f"execution-{job_id}"}

    def process_job(job):
        if job["id"] == "first":
            first_started.set()
            assert release_first.wait(timeout=10)
        elif job["id"] == "second":
            second_started.set()
            assert release_second.wait(timeout=10)
        else:
            third_started.set()
            assert release_third.wait(timeout=10)
        return True

    monkeypatch.setattr(sched, "create_execution", create_execution)
    monkeypatch.setattr(sched, "note_cron_execution", lambda _job: None)
    cancel_started = False

    class CoordinatedLock:
        def __init__(self):
            self._lock = threading.Lock()

        def acquire(self, *args):
            return self._lock.acquire(*args)

        def release(self):
            return self._lock.release()

        def __enter__(self):
            self._lock.acquire()
            return self

        def __exit__(self, *args):
            self._lock.release()
            if cancel_started and not snapshot.is_set():
                snapshot.set()
                assert continue_cancel.wait(timeout=5)

    monkeypatch.setattr(sched, "_running_lock", CoordinatedLock())
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        first_future = sched._submit_with_guard({"id": "first"}, pool, process_job)
        current_home = tmp_path / "profile-b"
        second_future = sched._submit_with_guard({"id": "second"}, pool, process_job)
        third_future = sched._submit_with_guard({"id": "third"}, pool, process_job)
        assert first_future is not None and second_future is not None and third_future is not None
        assert first_started.wait(timeout=2) and second_started.wait(timeout=2)
        cancelled = []
        canceller = threading.Thread(
            name="canceller",
            target=lambda: cancelled.extend(GatewayShutdownMixin._cancel_queued_cron_jobs()),
        )
        cancel_started = True
        canceller.start()
        assert snapshot.wait(timeout=2)
        release_first.set()
        assert third_started.wait(timeout=2)
        continue_cancel.set()
        canceller.join(timeout=5)
        assert not canceller.is_alive()
        assert cancelled == []
        assert sched.is_job_running("third", home=current_home)
        release_third.set()
        release_second.set()
        assert first_future.result(timeout=10) is True
        assert second_future.result(timeout=10) is True
        assert third_future.result(timeout=10) is True

    assert created == ["first", "second", "third"]
    assert sched.get_running_job_ids() == frozenset()


def test_shutdown_drain_wires_queued_cancellation():
    """The gateway shutdown sequence must call _cancel_queued_cron_jobs, not just define it."""
    import gateway.run_shutdown as run_shutdown_module
    from pathlib import Path

    source = Path(run_shutdown_module.__file__).read_text(encoding="utf-8")
    assert "def _cancel_queued_cron_jobs" in source
    call_sites = [
        line for line in source.splitlines()
        if "_cancel_queued_cron_jobs" in line and "def _cancel_queued_cron_jobs" not in line
    ]
    assert call_sites, "_cancel_queued_cron_jobs definido mas nunca chamado no drain"
