"""A false-negative liveness probe must not mark a live owner dead.

Measured 21/11/2026: a reclaim sweep terminalized 31 claims of the LIVE gateway
(pid 1696630, start-time fingerprint unchanged) as "Scheduler restarted after this
execution's owner exited ...". The dispatcher's handoff then raised instead of
firing and 20 cron ticks were lost with no owner recorded. /proc carrying the same
(pid, start-time) incarnation is stronger evidence than a "pid does not exist"
verdict, so the fingerprint wins.
"""

import os

from cron import executions
import gateway.status as gateway_status


def _patch_probe(monkeypatch, *, pid_exists: bool, current_fp):
    monkeypatch.setattr(gateway_status, "_pid_exists", lambda pid: pid_exists)
    monkeypatch.setattr(gateway_status, "get_process_start_time", lambda pid: current_fp)


def test_false_dead_verdict_with_matching_fingerprint_is_alive(monkeypatch):
    _patch_probe(monkeypatch, pid_exists=False, current_fp=43914759)
    assert executions._owner_is_live(1696630, 43914759) is True


def test_dead_verdict_with_different_fingerprint_stays_dead(monkeypatch):
    # Same pid number, different incarnation (PID reuse) must still be reclaimed.
    _patch_probe(monkeypatch, pid_exists=False, current_fp=44417141)
    assert executions._owner_is_live(1696630, 43914759) is False


def test_dead_verdict_without_fingerprint_read_stays_dead(monkeypatch):
    _patch_probe(monkeypatch, pid_exists=False, current_fp=None)
    assert executions._owner_is_live(1696630, 43914759) is False


def test_live_verdict_unchanged(monkeypatch):
    _patch_probe(monkeypatch, pid_exists=True, current_fp=43914759)
    assert executions._owner_is_live(os.getpid(), 43914759) is True


def test_unknown_probe_failure_is_alive(monkeypatch):
    def _boom(pid):
        raise RuntimeError("probe exploded")

    monkeypatch.setattr(gateway_status, "_pid_exists", _boom)
    assert executions._owner_is_live(1696630, 43914759) is True
