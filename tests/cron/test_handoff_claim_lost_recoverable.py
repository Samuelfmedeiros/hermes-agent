"""A claim lost before the external worker handoff is a recoverable race, not a job failure.

Measured 21/11/2026: a liveness false-negative reclaimed 31 claims owned by the LIVE gateway,
``mark_execution_handoff_pending`` then matched 0 rows, and the plain RuntimeError fell into
``run_one_job``'s generic "dispatch failed" lane — ``_deliver_crash_failure`` plus
``mark_job_run(False)`` — producing 19 spurious failure alerts for ticks a different owner
already owned.

Contract under test:
* ``cron.executions.ExecutionClaimLost`` names the condition (and stays a ``RuntimeError``
  so pre-existing catch-alls keep working).
* ``_launch_external_cron_worker`` raises it when the claim row no longer matches this owner.
* ``run_one_job`` treats it as recoverable: no crash-failure delivery, no ``mark_job_run``,
  returns ``True`` (the tick is handled, just not by us).
* Any OTHER handoff exception keeps the hard-failure behavior — the fix must not swallow
  genuine dispatch failures.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from cron import scheduler
from cron.executions import ExecutionClaimLost


@pytest.fixture
def hermes_home(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    (home / "cron").mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(scheduler, "_get_hermes_home", lambda: home)
    return home


def test_claim_lost_is_a_runtimeerror_subclass():
    assert issubclass(ExecutionClaimLost, RuntimeError)


def test_executions_connect_sets_busy_timeout(hermes_home):
    """The ledger connection must wait out contention instead of failing the tick.

    A claim sweep and the dispatching tick write the same executions.db; the driver default
    (5s) surfaced as "database is locked" churn during the 21/11 incident.
    """
    from cron import executions as executions_mod

    conn = executions_mod._connect()
    try:
        busy_timeout = conn.execute("PRAGMA busy_timeout").fetchone()[0]
        assert busy_timeout == 30000
        assert conn.execute(
            "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='executions'"
        ).fetchone()[0] == 1
    finally:
        conn.close()


def test_launch_worker_raises_claim_lost_when_claim_no_longer_matches(hermes_home, monkeypatch):
    """Row adopted/terminalized by another owner -> ExecutionClaimLost, with claim diagnostics."""
    import tools.process_registry as pr
    from tools.process_registry import GatewayChildDispatch

    monkeypatch.setattr(
        pr,
        "restart_safe_gateway_child_argv",
        lambda command, **_: GatewayChildDispatch("scoped", ["systemd-run", "--", *command]),
    )
    monkeypatch.setattr(scheduler, "mark_execution_handoff_pending", lambda _eid: None)
    from cron import executions
    monkeypatch.setattr(
        executions, "describe_execution_claim", lambda _eid: "actual status=unknown pid=0"
    )

    job = {"id": "job-race", "execution_id": "exec-race", "prompt": "work"}
    with pytest.raises(ExecutionClaimLost) as excinfo:
        scheduler._launch_external_cron_worker(job)

    message = str(excinfo.value)
    assert "claim changed before external worker handoff" in message
    assert "status=unknown" in message


def test_run_one_job_treats_claim_lost_as_recoverable(hermes_home, monkeypatch):
    """No crash-failure delivery, no mark_job_run(False): the other owner owns the outcome."""
    delivered = []
    marked = []

    def _raise_claim_lost(_job):
        raise ExecutionClaimLost(
            "cron execution claim changed before external worker handoff "
            "(expected process_id=gw pid=1; actual status=unknown process_id=gw pid=1)"
        )

    monkeypatch.setattr(scheduler, "_launch_external_cron_worker", _raise_claim_lost)
    monkeypatch.setattr(
        scheduler, "_deliver_crash_failure",
        lambda *a, **k: (delivered.append(a), (None, None))[1],
    )
    monkeypatch.setattr(
        scheduler, "mark_job_run",
        lambda *a, **k: marked.append((a, k)),
    )
    monkeypatch.setattr(scheduler, "finish_execution", lambda *a, **k: None)
    monkeypatch.setattr(scheduler, "note_cron_execution", lambda _job: None)

    job = {"id": "job-race", "execution_id": "exec-race", "name": "race",
           "deliver": "telegram:-1004404866162", "prompt": "work"}

    assert scheduler.run_one_job(job) is True
    assert delivered == []
    assert marked == []


def test_run_one_job_keeps_hard_failure_for_other_handoff_errors(hermes_home, monkeypatch):
    """A genuine dispatch failure must still deliver and mark the job failed."""
    delivered = []
    marked = []

    def _boom(_job):
        raise subprocess.SubprocessError("worker argv could not be built")

    monkeypatch.setattr(scheduler, "_launch_external_cron_worker", _boom)
    monkeypatch.setattr(
        scheduler, "_deliver_crash_failure",
        lambda *a, **k: (delivered.append(a), (None, None))[1],
    )
    monkeypatch.setattr(
        scheduler, "mark_job_run",
        lambda *a, **k: marked.append((a, k)),
    )
    monkeypatch.setattr(scheduler, "finish_execution", lambda *a, **k: None)
    monkeypatch.setattr(scheduler, "note_cron_execution", lambda _job: None)

    job = {"id": "job-boom", "execution_id": "exec-boom", "name": "boom",
           "deliver": "telegram:-1004404866162", "prompt": "work"}

    assert scheduler.run_one_job(job) is True
    assert len(delivered) == 1
    assert len(marked) == 1
    assert marked[0][0][1] is False
