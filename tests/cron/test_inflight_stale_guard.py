"""RED-first regression test for the cron in-flight claim leak (t_27b59583).

The leak
--------
``cron/scheduler.py`` tracks in-flight cron jobs in the module-level
``_running_job_ids`` set. ``_submit_with_guard`` adds a job id BEFORE the
future that owns its release exists: everything between the add and
``pool.submit`` — ``create_execution``, ``contextvars.copy_context()``, and
once running, the whole pre-future body of ``run_one_job`` (SessionDB
construction around L3150-3161, agent import/build, config load) — has no
``finally`` that discards the id. If any of it throws or hangs, the release
path in ``_run_and_release``'s ``finally`` never runs. Every later tick then
short-circuits with ``cron.scheduler: Job '<x>' already running — skipping``
with no ``last_error``, no failure counter, and no alert, until the whole
gateway process restarts (incident: jarvis ``board-pm-triage-*`` jobs,
2026-08-02).

This file is committed BEFORE the fix (red-first). Against the unfixed
scheduler these tests MUST FAIL: the stale id is never released, so the
primary assertion (``job_id not in get_running_job_ids()`` after a tick)
fails. The implementation task (t_3778a491) makes them pass by adding the
bounded stale-entry guard: on each tick, a claim older than
``max(2 * interval, floor)`` with no live future is force-released, logged
with a countable ``cron.inflight.forced_release`` signal, and surfaced via
``mark_job_run(..., success=False, error=...)`` as ``last_error``.

Design notes
------------
- The job store persists ``schedule`` as an already-parsed DICT
  (``{"kind": "interval", "minutes": N}``), not the string form
  ``parse_schedule`` consumes — the fixtures use the persisted dict shape.
- The guard's age bookkeeping (``_running_since`` / ``_running_futures`` /
  ``get_inflight_guard_stats``) does not exist yet on the unfixed scheduler.
  The helpers reference it defensively (``getattr``/``hasattr``) so the SAME
  file runs cleanly against both the red (unfixed) and the green (fixed)
  implementation; the leak simulation is identical either way — an id in
  ``_running_job_ids`` with no future ever installed.
"""

import time
from datetime import datetime, timezone, UTC
from unittest.mock import patch

import pytest

import cron.scheduler as sched


@pytest.fixture(autouse=True)
def _clean_inflight():
    """Reset the in-memory running set so tests are isolated.

    Clears the guard bookkeeping defensively: on the unfixed scheduler only
    ``_running_job_ids`` exists; the age/future dicts and counters appear
    with the fix, and clearing them keeps the same file hermetic on both.
    """
    sched._running_job_ids.clear()
    for attr in ("_running_since", "_running_futures", "_forced_releases",
                 "_started_job_ids", "_running_registration_owners"):
        obj = getattr(sched, attr, None)
        if obj is not None:
            obj.clear()
    if hasattr(sched, "_forced_release_count"):
        sched._forced_release_count = 0
    yield
    sched._running_job_ids.clear()
    for attr in ("_running_since", "_running_futures", "_forced_releases",
                 "_started_job_ids", "_running_registration_owners"):
        obj = getattr(sched, attr, None)
        if obj is not None:
            obj.clear()


def _job(job_id="wedged", minutes=60, kind="interval", cron_expr=None,
         repeat=None):
    """Build a job row using the PERSISTED schedule dict shape."""
    if kind == "interval":
        schedule = {
            "kind": "interval",
            "minutes": minutes,
            "display": f"every {minutes}m",
        }
    elif kind == "cron":
        expr = cron_expr or "0 9 * * 1"
        schedule = {"kind": "cron", "expr": expr, "display": expr}
    else:
        schedule = {
            "kind": "once",
            "run_at": "2030-01-01T00:00:00",
            "display": "once at 2030-01-01 00:00",
        }
    job = {
        "id": job_id,
        "name": f"board-pm-triage-{job_id}",
        "schedule": schedule,
    }
    if repeat is not None:
        job["repeat"] = repeat
    return job


def _inject_stale_claim(job_id: str, home) -> None:
    """Simulate the leak exactly as the incident left it: the job id is in
    the running set but no future was ever installed, so the release path in
    the worker's ``finally`` can never run.

    On the unfixed scheduler ``_running_job_ids`` is the only bookkeeping, so
    this is precisely the shape of the real wedge. Once the bounded guard
    lands it also records an old start time — 6h ago, far past
    ``max(2 * 60m interval, 30m floor)`` — so the claim is past its
    allowance on the first sweep.
    """
    sched._running_job_ids.add(sched._inflight_key(job_id, home))
    running_since = getattr(sched, "_running_since", None)
    if running_since is not None:
        running_since[sched._inflight_key(job_id, home)] = time.time() - 6 * 60 * 60  # 6h old


class TestStaleInflightLeak:
    def test_stale_claim_is_force_released_and_reported_after_tick(
        self, tmp_path, caplog
    ):
        """The regression: a leaked in-flight claim must be force-released by
        the next tick, surface as ``last_error``, and emit a countable
        signal — instead of silently skipping every fire until the gateway
        process restarts."""
        job = _job(job_id="board-pm-triage-wedged", minutes=60)
        job_id = job["id"]
        _inject_stale_claim(job_id, tmp_path)

        with caplog.at_level("WARNING"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.jobs.load_jobs", return_value=[job]), \
             patch.object(sched, "get_due_jobs", return_value=[]), \
             patch.object(sched, "mark_job_run") as mark:
            sched.tick(verbose=False)

        # RED: on the unfixed scheduler the tick never releases the id — it
        # short-circuits with "already running — skipping" and the id stays
        # in the set forever, so this assertion FAILS and proves the leak.
        assert job_id not in sched.get_running_job_ids()

        # GREEN (after the bounded guard): the release surfaces as a failure
        # on the job row instead of silence…
        assert mark.call_count == 1
        args = mark.call_args.args
        assert args[0] == job_id
        assert args[1] is False
        assert "in-flight" in args[2]

        # …and emits the countable forced-release signal (log + probe stats).
        assert any(
            "cron.inflight.forced_release" in r.message for r in caplog.records
        )
        stats = sched.get_inflight_guard_stats()
        assert stats["forced_releases"] == 1

    def test_young_inflight_claim_is_not_force_released(self, tmp_path):
        """Bound the guard: a claim younger than its allowance (and with no
        future) is left alone — the sweep must not double-dispatch healthy
        long-running jobs. Passes on both the red and the fixed code."""
        job = _job(job_id="young", minutes=60)
        job_id = job["id"]
        sched._running_job_ids.add(sched._inflight_key(job_id, tmp_path))
        running_since = getattr(sched, "_running_since", None)
        if running_since is not None:
            running_since[job_id] = time.time() - 60  # 1 minute old

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.jobs.load_jobs", return_value=[job]), \
             patch.object(sched, "get_due_jobs", return_value=[]), \
             patch.object(sched, "mark_job_run") as mark:
            sched.tick(verbose=False)

        assert job_id in sched.get_running_job_ids()
        mark.assert_not_called()


class TestJobIntervalMinutes:
    """Allowance inputs come from the PERSISTED dict schedule shape, not the
    string form parse_schedule consumes (review Blocker 1)."""

    def test_reads_persisted_interval_dict(self):
        job = _job(minutes=4320)
        assert sched._job_interval_minutes(job) == 4320.0

    def test_reads_persisted_cron_dict(self):
        # */15 every 15 minutes → cadence 15m.
        job = _job(kind="cron", cron_expr="*/15 * * * *")
        assert sched._job_interval_minutes(job) == 15.0

    def test_reads_persisted_weekly_cron_dict(self):
        # 0 9 * * 1 fires weekly → cadence 7*24*60 = 10080m.
        job = _job(kind="cron", cron_expr="0 9 * * 1")
        assert sched._job_interval_minutes(job) == 7 * 24 * 60

    def test_string_fallback_still_works(self):
        # Defensive fallback for programmatic callers.
        job = {"id": "x", "schedule": "every 60m"}
        assert sched._job_interval_minutes(job) == 60.0

    def test_oneshot_has_no_interval(self):
        job = _job(kind="once")
        assert sched._job_interval_minutes(job) is None

    def test_garbage_returns_none(self):
        job = {"id": "x", "schedule": {"kind": "bogus"}}
        assert sched._job_interval_minutes(job) is None


class TestStaleInflightSweep:
    """Unit-level bound checks on sweep_stale_inflight itself."""

    def test_allowance_is_at_least_two_intervals(self, tmp_path):
        """A slow-but-healthy 6h job is not clipped by the 30m floor."""
        job = _job(minutes=360)
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 4 * 60 * 60  # 4h < 12h

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids()

    def test_allowance_honors_persisted_4320m_row(self, tmp_path):
        """The real guide-curator row (4320m) gets a 144h allowance, not the
        30m floor — the Blocker-1 regression against the live store shape."""
        job = _job(job_id="guide-curator", minutes=4320)
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 4 * 60 * 60  # 4h ≪ 144h

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids()

    def test_cron_allowance_not_clipped_to_floor(self, tmp_path):
        """A weekly cron job (cadence 10080m) is not clipped at 30m: a 24h
        claim is still healthy (allowance 20160m)."""
        job = _job(job_id="weekly", kind="cron", cron_expr="0 9 * * 1")
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 24 * 60 * 60

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids()

    def test_live_future_is_never_released(self, tmp_path):
        """A claim with a genuinely executing future is left alone even when
        old — the sweep must not double-dispatch healthy long-running jobs."""
        import concurrent.futures

        job = _job()
        fut: concurrent.futures.Future = concurrent.futures.Future()
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 10 * 60 * 60
        sched._running_futures[sched._inflight_key(job["id"], tmp_path)] = fut
        # A claim with a genuinely executing future is started work (direct-worker path).
        sched._started_job_ids.add(sched._inflight_key(job["id"], tmp_path))

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids()
        fut.set_result(True)

        # Once the future is done but the id somehow survived, it IS stale.
        with patch.object(sched, "mark_job_run"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == [job["id"]]

    def test_pending_sentinel_released_when_submit_hung(self, tmp_path):
        """A claim whose submit path hung stays _FUTURE_PENDING past its
        allowance (the SessionDB-init wedge class) and must be released."""
        job = _job()
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 5 * 60 * 60
        sched._running_futures[sched._inflight_key(job["id"], tmp_path)] = sched._FUTURE_PENDING

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == [job["id"]]
        assert mark.call_count == 1

    def test_pending_sentinel_young_claim_is_not_released(self, tmp_path):
        """A young pending claim (submit still in flight) is safe."""
        job = _job()
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 60  # 1 minute
        sched._running_futures[sched._inflight_key(job["id"], tmp_path)] = sched._FUTURE_PENDING

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        # Pending-sentinel claim: dedup still holds, but it is not started work
        # for the shutdown drain (it has no worker running it yet).
        assert job["id"] not in sched.get_running_job_ids()
        assert sched.is_job_running(job["id"], home=tmp_path)
        mark.assert_not_called()

    def test_finite_repeat_job_released_without_mark_job_run(self, tmp_path):
        """A forced release must not consume a finite repeat budget or
        auto-delete the row; the claim is released, the row untouched."""
        job = _job(repeat={"times": 1, "completed": 0})
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 5 * 60 * 60

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == [job["id"]]
        assert job["id"] not in sched.get_running_job_ids()
        mark.assert_not_called()
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1

    def test_claim_without_timestamp_is_adopted_then_swept(self, tmp_path):
        """An id injected with no recorded start (pre-guard claim) must not be
        released immediately, but must become sweepable."""
        job = _job()
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
            assert sched._inflight_key(job["id"], tmp_path) in sched._running_since
            sched._running_since[sched._inflight_key(job["id"], tmp_path)] -= 5 * 60 * 60
            with patch.object(sched, "mark_job_run"):
                assert sched.sweep_stale_inflight([job]) == [job["id"]]



class TestWedgedJobRefiresWithoutRestart:
    def test_tick_sweeps_then_dispatches_the_previously_wedged_job(self, tmp_path):
        """End-to-end symptom: before the fix, tick() returned 0 forever."""
        job = dict(_job(), enabled=True, next_run_at="2020-01-01T00:00:00",
                   deliver="local")
        sched._running_job_ids.add(sched._inflight_key(job["id"], tmp_path))
        sched._running_since[sched._inflight_key(job["id"], tmp_path)] = time.time() - 6 * 60 * 60

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch.object(sched, "get_due_jobs", return_value=[job]), \
             patch("cron.jobs.load_jobs", return_value=[job]), \
             patch.object(sched, "advance_next_runs"), \
             patch.object(sched, "mark_job_run"), \
             patch.object(sched, "create_execution", return_value={"id": "exec-1"}), \
             patch.object(sched, "finish_execution"), \
             patch.object(sched, "run_one_job", return_value=True):
            n = sched.tick(verbose=False)

        assert n == 1, "wedged job must fire again without a gateway restart"
        assert job["id"] not in sched.get_running_job_ids()
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1


class TestLedgerTerminalReconciliation:
    """Persisted-state recovery path (t_8b5480b3).

    The age-only sweep released claims older than ``max(2 * interval, floor)``,
    but a leaked claim could be YOUNG (inside its allowance) while the durable
    executions ledger already proved the last run ended — e.g. the 2026-08-14
    recurring-router wedge, which survived a gateway restart because the age
    bound alone could not see a run the ledger had already finished.  This
    class tests the ledger reconciliation: an in-memory claim whose job's
    MOST RECENT execution row is terminal (completed/failed/unknown) is stale
    by construction and is force-released regardless of in-memory age, so the
    recurring job re-dispatches on the next tick without force-run/resume.

    RED first: on the age-only sweep (main before this change) a young leaked
    claim with a terminal ledger row is NOT released — it stays wedged.  With
    the ledger reconciliation it IS released (and, because a terminal ledger
    row is authoritative, WITHOUT a synthetic mark_job_run failure).

    Race guard (salvage follow-up): the terminal row must belong to THIS
    claim — ``claimed_at >= _running_since[job_id]``.  A terminal row OLDER
    than the in-memory claim is the PREVIOUS run's outcome (the normal state
    for a recurring job between try_register_running_job and
    create_execution, or while the worker's finally block hasn't released
    yet) and must never force-release a healthy fresh claim.
    """

    @staticmethod
    def _row_at(offset_seconds: float) -> str:
        """ISO claimed_at at now+offset (aware, local tz)."""
        return datetime.fromtimestamp(
            time.time() + offset_seconds, tz=UTC
        ).isoformat()

    def _inject_young_claim(self, job_id: str, home) -> None:
        """Claim is YOUNG (inside the 30m floor) so only the ledger-terminal
        path, never the age path, can release it."""
        sched._running_job_ids.add(sched._inflight_key(job_id, home))
        if hasattr(sched, "_running_since"):
            sched._running_since[sched._inflight_key(job_id, home)] = time.time() - 60  # 1 minute old

    def test_young_claim_with_terminal_ledger_row_is_released(self, tmp_path):
        """RED/GREEN: a terminal ledger row from THIS claim's run proves the
        run ended, so a young leaked claim must be force-released even though
        its in-memory age is inside the allowance (the age-only sweep alone
        would leave it)."""
        job = _job(job_id="ledger-terminal", minutes=10)
        job_id = job["id"]
        self._inject_young_claim(job_id, tmp_path)

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={
                 job_id: {"status": "failed", "id": "exec-x",
                          "claimed_at": self._row_at(-30)},  # after claim (-60)
             }), \
             patch.object(sched, "mark_job_run") as mark:
            released = sched.sweep_stale_inflight([job])

        # RED on the age-only sweep: the young claim is NOT released.  GREEN
        # with the ledger reconciliation: it IS released.
        assert job_id in released, "terminal ledger row must force-release the claim"
        assert job_id not in sched.get_running_job_ids()
        # Ledger-terminal is authoritative: no synthetic failure written.
        mark.assert_not_called()

    def test_terminal_row_from_previous_run_does_not_release_fresh_claim(self, tmp_path):
        """RACE GUARD: a terminal row OLDER than the in-memory claim is the
        PREVIOUS run's outcome — the fresh claim (e.g. in the window between
        try_register_running_job and create_execution, or a finished run whose
        worker finally hasn't run) must NOT be force-released; releasing it
        would double-dispatch the job."""
        job = _job(job_id="prev-run-terminal", minutes=10)
        job_id = job["id"]
        self._inject_young_claim(job_id, tmp_path)

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={
                 job_id: {"status": "completed", "id": "exec-prev",
                          "claimed_at": self._row_at(-600)},  # before claim (-60)
             }), \
             patch.object(sched, "mark_job_run"):
            released = sched.sweep_stale_inflight([job])

        assert job_id not in released, (
            "previous run's terminal row must not release a fresh claim"
        )
        assert job_id in sched.get_running_job_ids()

    def test_terminal_row_without_claimed_at_fails_closed(self, tmp_path):
        """A terminal row with no parseable claimed_at cannot be attributed to
        this claim — the ledger path must fail closed and leave the claim to
        the age bound."""
        job = _job(job_id="no-claimed-at", minutes=10)
        job_id = job["id"]
        self._inject_young_claim(job_id, tmp_path)

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={
                 job_id: {"status": "failed", "id": "exec-x"},
             }), \
             patch.object(sched, "mark_job_run"):
            released = sched.sweep_stale_inflight([job])

        assert job_id not in released
        assert job_id in sched.get_running_job_ids()

    def test_young_claim_without_ledger_row_is_not_released(self, tmp_path):
        """A young claim whose job has NO execution row at all (the claim was
        taken but create_execution never ran) is left to the age bound — the
        ledger reconciliation must not release claims it cannot prove ended."""
        job = _job(job_id="no-ledger-row", minutes=10)
        job_id = job["id"]
        self._inject_young_claim(job_id, tmp_path)

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={}), \
             patch.object(sched, "mark_job_run"):
            released = sched.sweep_stale_inflight([job])

        assert job_id not in released
        assert job_id in sched.get_running_job_ids()

    def test_young_claim_with_running_ledger_row_is_not_released(self, tmp_path):
        """A young claim whose job is genuinely still running per the ledger
        ('claimed'/'running' row) is never released — reconciliation must not
        double-dispatch a healthy long-running job."""
        job = _job(job_id="still-running", minutes=10)
        job_id = job["id"]
        self._inject_young_claim(job_id, tmp_path)

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={
                 job_id: {"status": "running", "id": "exec-y"},
             }), \
             patch.object(sched, "mark_job_run"):
            released = sched.sweep_stale_inflight([job])

        assert job_id not in released
        assert job_id in sched.get_running_job_ids()

    def test_old_claim_with_terminal_ledger_row_still_released_once(self, tmp_path):
        """An old claim with a terminal ledger row is released by the ledger
        path (one release) — it must not double-release or double-count."""
        job = _job(job_id="old-terminal", minutes=10)
        job_id = job["id"]
        sched._running_job_ids.add(sched._inflight_key(job_id, tmp_path))
        if hasattr(sched, "_running_since"):
            sched._running_since[sched._inflight_key(job_id, tmp_path)] = time.time() - 6 * 60 * 60  # 6h old

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch("cron.executions.latest_executions", return_value={
                 job_id: {"status": "completed", "id": "exec-z",
                          "claimed_at": self._row_at(-3 * 60 * 60)},  # after claim (-6h)
             }), \
             patch.object(sched, "mark_job_run") as mark:
            released = sched.sweep_stale_inflight([job])

        assert job_id in released
        assert job_id not in sched.get_running_job_ids()
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1
        mark.assert_not_called()  # authoritative ledger row, no synthetic failure


class TestSlotStarvedRelease:
    """The pending_slot storm: a claim whose worker never started because it is
    parked in ``_acquire_host_slot`` waiting for a GLOBAL host slot.

    The wedge (job ``012f6d36394d``, 17/12/2026): the gateway multiplexes every
    profile in ONE process, and the host slot pool is process-global
    (``_HOST_JOB_SLOTS``, default 2). A claim submitted behind other long jobs
    never reaches ``_started_job_ids`` — it sits queued, future alive but not
    started — while its dedup claim in ``_running_job_ids`` makes every later
    fire log ``already running — skipping``. The result is 296 jobs with
    ``pending_slot`` stamped and zero fires. Past the allowance that queued
    claim IS the wedge: it must be released, its registration Event signalled
    (the same atomic pattern ``cancel_queued_jobs`` uses) and its future
    cancelled, so the parked worker aborts instead of double-dispatching the
    job when a slot frees.
    """

    def _inject_queued_claim(self, job_id, home, *, age_hours=6, event=None):
        """A claim registered but never started: live future, not in
        ``_started_job_ids``, past its allowance, waiting for a host slot."""
        import concurrent.futures

        key = sched._inflight_key(job_id, home)
        event = threading.Event() if event is None else event
        sched._running_job_ids.add(key)
        sched._running_since[key] = time.time() - age_hours * 60 * 60
        fut: concurrent.futures.Future = concurrent.futures.Future()
        sched._running_futures[key] = fut
        sched._running_registration_owners[key] = event
        return fut, event

    def test_queued_for_slot_claim_released_past_allowance(self, tmp_path):
        """A queued-for-slot claim past its allowance must be released and
        reported, ending the 'already running — skipping' starvation."""
        job = _job()
        job_id = job["id"]
        fut, event = self._inject_queued_claim(job_id, tmp_path)
        assert not fut.done()

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            released = sched.sweep_stale_inflight([job])

        assert job_id in released
        assert job_id not in sched.get_running_job_ids()
        assert event.is_set()          # the parked worker learns to abort
        assert fut.cancelled()        # and its future is cancelled
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1
        mark.assert_called_once()

    def test_slot_starved_release_logs_reason_and_future_state(self, tmp_path):
        """The WARNING must identify the wedge class (``reason=slot-starved``,
        ``future=queued-for-slot``) so the incident is diagnosable from logs."""
        job = _job()
        job_id = job["id"]
        self._inject_queued_claim(job_id, tmp_path)

        with patch.object(sched, "mark_job_run"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path), \
             patch.object(sched, "logger") as mock_logger:
            sched.sweep_stale_inflight([job])

        warnings = [
            c for c in mock_logger.warning.call_args_list
            if c.args and "cron.inflight.forced_release" in str(c.args[0])
        ]
        assert warnings, "no forced_release warning emitted"
        reason, name, logged_id, age, allowance, future_state = warnings[0].args
        assert reason == "slot-starved"
        assert logged_id == job_id
        assert name == job["name"]
        assert age > allowance          # age is what qualified it as stale
        assert future_state == "queued-for-slot"

    def test_queued_for_slot_claim_kept_within_allowance(self, tmp_path):
        """A queued claim INSIDE its allowance is a slot wait like any other
        and must not be released — releasing it would double-dispatch."""
        job = _job()
        job_id = job["id"]
        fut, event = self._inject_queued_claim(job_id, tmp_path, age_hours=0.25)  # 15m

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            released = sched.sweep_stale_inflight([job])

        assert released == []
        assert event.is_set() is False
        assert fut.cancelled() is False
        assert mark.assert_not_called() is None

    def test_started_worker_is_never_slot_starved(self, tmp_path):
        """Once the worker acquires the slot and becomes started work it is
        real execution, however long it runs — never slot-starved."""
        job = _job()
        job_id = job["id"]
        fut, event = self._inject_queued_claim(job_id, tmp_path)
        sched._started_job_ids.add(sched._inflight_key(job_id, tmp_path))

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            released = sched.sweep_stale_inflight([job])

        assert released == []
        assert job_id in sched.get_running_job_ids()
        assert event.is_set() is False
        assert fut.cancelled() is False
        mark.assert_not_called()

    def test_slot_starved_release_does_not_consume_finite_repeat(self, tmp_path):
        """A forced release is not a run: the finite repeat budget is preserved
        and the row stays in place so the job re-fires normally."""
        job = _job(repeat={"times": 1, "completed": 0})
        job_id = job["id"]
        self._inject_queued_claim(job_id, tmp_path)

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            released = sched.sweep_stale_inflight([job])

        assert job_id in released
        mark.assert_not_called()
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1

    def test_released_slot_claim_can_be_registered_again(self, tmp_path):
        """After release the dedup claim is gone, so the SAME job can be
        registered again — the refire that was being starved actually happens."""
        job = _job()
        job_id = job["id"]
        fut, event = self._inject_queued_claim(job_id, tmp_path)

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == [job_id]
        mark.assert_called_once()

        # The dedup claim no longer reports the job as running...
        assert sched.is_job_running(job_id, home=tmp_path) is False
        # ...and a fresh registration succeeds (the next fire can proceed).
        new_owner = threading.Event()
        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.try_register_running_job(job_id, owner=new_owner)


def _inject_queued_for_slot_claim(job_id: str, home, *, age_seconds: float,
                                  minutes: int = 60) -> tuple:
    """Simulate a submission parked in ``_acquire_host_slot``: a LIVE future that
    never became ``started`` (so it is not active work) while the dedup claim
    blocks every later fire ("already running — skipping").

    Returns ``(key, future, registration_event)`` — the worker's own objects —
    so the test can assert what the release does to them.
    """
    import concurrent.futures
    import threading

    key = sched._inflight_key(job_id, home)
    fut: concurrent.futures.Future = concurrent.futures.Future()
    registration_event = threading.Event()
    sched._running_job_ids.add(key)
    sched._running_since[key] = time.time() - age_seconds
    sched._running_futures[key] = fut
    sched._running_registration_owners[key] = registration_event
    # NOT in ``_started_job_ids``: the worker is queued waiting for a global
    # host slot, never running the job.
    return key, fut, registration_event


class TestSlotStarvedRelease:
    """The pending_slot storm: with ``_HOST_JOB_SLOTS`` exhausted elsewhere, an
    executor submission parks in ``_acquire_host_slot`` forever. Its dedup claim
    (registered BEFORE ``pool.submit`` returned) then makes every later tick
    log "already running — skipping", so the job never runs again and its
    ``pending_slot`` stamp accumulates in ``jobs.json`` (incident: job
    ``012f6d36394d``, 296 jobs wedged this way on 2026-12-17).

    Past the allowance a queued-for-slot claim is NOT healthy work: the worker
    is not executing anything. The sweep must release the claim, cancel the
    future and set the worker's registration Event (the same atomic pattern as
    ``cancel_queued_jobs``) so the parked worker aborts instead of running the
    job late when a slot frees — which would double-dispatch.
    """

    def test_queued_for_slot_claim_is_released_past_allowance(self, tmp_path):
        """The core release: claim, future, age bookkeeping all cleared."""
        import concurrent.futures  # noqa: F401  (documents the future type)

        job = _job(minutes=30)
        key, fut, owner_event = _inject_queued_for_slot_claim(
            job["id"], tmp_path, age_seconds=5 * 60 * 60)

        with patch.object(sched, "mark_job_run"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            released = sched.sweep_stale_inflight([job])

        assert job["id"] in released
        assert job["id"] not in sched.get_running_job_ids()
        assert key not in sched._running_job_ids
        assert key not in sched._running_since
        assert key not in sched._running_futures
        assert sched.get_inflight_guard_stats()["forced_releases"] == 1

    def test_slot_starved_release_signals_owner_and_cancels_future(self, tmp_path):
        """The parked worker must be told to abort: registration Event set and
        the future cancelled — otherwise it runs the job late on slot release.
        """
        job = _job(minutes=30)
        key, fut, owner_event = _inject_queued_for_slot_claim(
            job["id"], tmp_path, age_seconds=5 * 60 * 60)
        assert not owner_event.is_set()
        assert not fut.cancelled()

        with patch.object(sched, "mark_job_run"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            sched.sweep_stale_inflight([job])

        assert owner_event.is_set()
        assert fut.cancelled()
        # Owner bookkeeping goes too, so a late cancel() cannot find a stale entry.
        assert key not in sched._running_registration_owners

    def test_slot_starved_release_logs_reason_and_future_state(self, tmp_path, caplog):
        """The probe signal must carry ``reason=slot-starved`` and
        ``future=queued-for-slot`` so the pending_slot storm is diagnosable
        from the forced-release log line alone."""
        import logging

        job = _job(minutes=30, job_id="slot-starved-log")
        _inject_queued_for_slot_claim(job["id"], tmp_path, age_seconds=5 * 60 * 60)

        with caplog.at_level(logging.WARNING, logger="cron.scheduler"), \
             patch.object(sched, "mark_job_run"), \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            sched.sweep_stale_inflight([job])

        lines = [r for r in caplog.records
                 if getattr(r, "msg", "") and "event=forced_release" in str(r.msg)]
        assert lines, f"no forced_release log line; got {[r.msg for r in caplog.records]}"
        record = lines[-1]
        assert record.args[0] == "slot-starved"
        assert record.args[5] == "queued-for-slot"

    def test_slot_starved_release_writes_last_error(self, tmp_path):
        """No ledger row exists for a never-started claim, so ``last_error`` is
        how the release surfaces to the operator."""
        job = _job(minutes=30)
        _inject_queued_for_slot_claim(job["id"], tmp_path, age_seconds=5 * 60 * 60)

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            sched.sweep_stale_inflight([job])

        mark.assert_called_once()
        args, kwargs = mark.call_args
        assert args[0] == job["id"]
        assert args[1] is False
        assert "force-released" in args[2]

    def test_young_queued_for_slot_claim_is_not_released(self, tmp_path):
        """A submission still waiting for a slot inside its allowance is healthy
        contention — releasing it would double-dispatch a running job."""
        job = _job(minutes=30)
        _inject_queued_for_slot_claim(job["id"], tmp_path, age_seconds=60)

        with patch.object(sched, "mark_job_run") as mark, \
             patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids() or \
            sched.is_job_running(job["id"], home=tmp_path)
        mark.assert_not_called()
        assert sched.get_inflight_guard_stats()["forced_releases"] == 0

    def test_started_worker_is_never_slot_starved(self, tmp_path):
        """A future that DID become ``started`` is genuinely running the job —
        the sweep must never treat real work as a starved slot."""
        import concurrent.futures
        import threading

        job = _job(minutes=30)
        key = sched._inflight_key(job["id"], tmp_path)
        fut: concurrent.futures.Future = concurrent.futures.Future()
        sched._running_job_ids.add(key)
        sched._running_since[key] = time.time() - 10 * 60 * 60  # 10h old
        sched._running_futures[key] = fut
        sched._started_job_ids.add(key)
        sched._running_registration_owners[key] = threading.Event()

        with patch.object(sched, "_get_hermes_home", return_value=tmp_path):
            assert sched.sweep_stale_inflight([job]) == []
        assert job["id"] in sched.get_running_job_ids()
        assert not sched._running_registration_owners[key].is_set()
        assert not fut.cancelled()
        fut.set_result(True)
