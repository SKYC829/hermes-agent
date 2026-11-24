"""Bounded retry for per-request content-policy refusals in the cron run body.

The four invariants under test: retried ONLY for the content-policy refusal
class, bounded to ``CONTENT_POLICY_MAX_ATTEMPTS`` total attempts, exactly one
outcome out of the seam (no double save / double delivery — the deliver tail runs
once on the final attempt), and the final failure surfaces with the exact error
text the no-retry path produced before.
"""
import threading

import pytest

import cron.content_policy_retry as cpr
import cron.scheduler as s

REFUSAL_TEXT = (
    "RuntimeError: content_policy_blocked: The request was rejected because it "
    "was considered high risk"
)


class _FakeJobConfig:
    cfg = {}
    model = "test-model"


class _FakeSetup:
    blocked = None
    model = "test-model"
    fallback_notice = ""


class _FakeRunScope:
    workdir = None
    task_id = "task-1"

    def __init__(self, *args, **kwargs):
        pass

    def enter(self):
        pass

    def exit(self):
        pass


def _refusal_result():
    """The conversation loop's content-policy verdict shape
    (``agent/conversation_loop._content_policy_blocked_result``)."""
    return {
        "final_response": "⚠️ content policy blocked",
        "messages": [],
        "api_calls": 1,
        "completed": False,
        "failed": True,
        "error": "content_policy_blocked: The request was rejected because it was "
                 "considered high risk",
        "failure_reason": "content_policy_blocked",
        "failure_retryable": False,
    }


def _success_result(response="REPORT-OK"):
    return {"final_response": response, "messages": [], "api_calls": 2,
            "completed": True, "failed": False, "error": None}


def _failure_result(error):
    return {"final_response": "", "messages": [], "api_calls": 1,
            "completed": False, "failed": True, "error": error}


# ── classification ──────────────────────────────────────────────────────────


@pytest.mark.parametrize("text", [
    REFUSAL_TEXT,
    "content_policy_blocked",
    "finish_reason=content_filter",
    "Model declined to respond (finish_reason=content_filter). model=x provider=y",
    "Model Declined To Respond",
])
def test_is_content_policy_refusal_matches_refusal_signatures(text):
    assert cpr.is_content_policy_refusal(text)


@pytest.mark.parametrize("text", [
    None, "",
    "RuntimeError: rate_limit: HTTP 429",
    "Timeout: provider did not answer in time",
    "auth: invalid api key",
    "RuntimeError: agent reported failure",
])
def test_is_content_policy_refusal_ignores_other_failures(text):
    assert not cpr.is_content_policy_refusal(text)


def test_is_content_policy_refusal_reads_typed_verdict():
    assert cpr.is_content_policy_refusal("terse", {"failure_reason": "content_policy_blocked"})
    assert not cpr.is_content_policy_refusal("terse", {"failure_reason": "timeout"})


# ── retry behavior ──────────────────────────────────────────────────────────


def test_refusal_triggers_retry_then_success(monkeypatch):
    """One refusal is re-run; the SUCCESS attempt's outcome is what surfaces
    (the intermediate failure is never returned — nothing to deliver twice)."""
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    calls = []

    def attempt(n):
        calls.append(n)
        if n == 1:
            raise RuntimeError(REFUSAL_TEXT)
        return "final-output"

    assert cpr.run_with_content_policy_retry(attempt, job_id="j") == "final-output"
    assert calls == [1, 2]


def test_other_errors_fail_fast_without_retry(monkeypatch):
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    calls = []
    boom = RuntimeError("rate_limit: HTTP 429")

    def attempt(n):
        calls.append(n)
        raise boom

    with pytest.raises(RuntimeError) as excinfo:
        cpr.run_with_content_policy_retry(attempt, job_id="j")
    # Final semantics unchanged: the ORIGINAL error object, unwrapped.
    assert excinfo.value is boom
    assert calls == [1]


def test_retries_are_bounded(monkeypatch):
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    calls = []

    def attempt(n):
        calls.append(n)
        raise RuntimeError(REFUSAL_TEXT)

    with pytest.raises(RuntimeError) as excinfo:
        cpr.run_with_content_policy_retry(attempt, job_id="j")
    assert calls == [1, 2, 3]  # 1 initial + 2 retries, hard ceiling
    assert cpr.CONTENT_POLICY_MAX_ATTEMPTS == 3
    assert "content_policy_blocked" in str(excinfo.value)


def test_cancel_during_wait_stops_retrying(monkeypatch):
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "30")
    cancel = threading.Event()
    calls = []

    def attempt(n):
        calls.append(n)
        cancel.set()  # operator cancel / claim loss arrives while we wait
        raise RuntimeError(REFUSAL_TEXT)

    with pytest.raises(RuntimeError):
        cpr.run_with_content_policy_retry(attempt, cancel_event=cancel, job_id="j")
    assert calls == [1]  # no further attempts after the cancel


def test_attempt_and_delay_env_overrides(monkeypatch):
    monkeypatch.setenv(cpr.CONTENT_POLICY_MAX_ATTEMPTS_ENV, "1")
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    assert cpr.max_attempts() == 1
    calls = []

    def attempt(n):
        calls.append(n)
        raise RuntimeError(REFUSAL_TEXT)

    with pytest.raises(RuntimeError):
        cpr.run_with_content_policy_retry(attempt, job_id="j")
    assert calls == [1]  # the knob is honored: no retries at 1 attempt


def test_env_values_clamp_and_fall_back(monkeypatch):
    monkeypatch.setenv(cpr.CONTENT_POLICY_MAX_ATTEMPTS_ENV, "0")
    assert cpr.max_attempts() == 1
    monkeypatch.setenv(cpr.CONTENT_POLICY_MAX_ATTEMPTS_ENV, "not-a-number")
    assert cpr.max_attempts() == cpr.CONTENT_POLICY_MAX_ATTEMPTS
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "-3")
    assert cpr.retry_delay_seconds() == 0.0
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "12.5")
    assert cpr.retry_delay_seconds() == 12.5


def test_wait_before_retry_honors_cancel_and_expiry():
    cancel = threading.Event()
    cancel.set()
    assert cpr.wait_before_retry(30.0, cancel) is False
    assert cpr.wait_before_retry(0.0, None) is True


# ── run_job / run_one_job integration: one fire, one delivery ────────────────


def _patch_run_body(monkeypatch, results, attempts):
    """Drive the REAL ``run_job`` body with its side-effecting internals faked.
    ``results`` is the per-attempt conversation script (last entry repeats)."""
    import cron.scheduler_session_cleanup as cleanup
    from gateway import session_cron

    def fake_watchdog(agent, prompt, job, job_id, job_name, task_id, cancel_event,
                      worker_state=None):
        idx = len(attempts)
        attempts.append(idx + 1)
        return dict(results[idx] if idx < len(results) else results[-1])

    # run_job's `from run_agent import AIAgent` must not drag in hermes_bootstrap's
    # package activation (it reads the REAL home's manifest — banned by home_io_guard).
    import sys
    import types
    run_agent_stub = types.ModuleType("run_agent")
    run_agent_stub.AIAgent = type("AIAgent", (), {})
    monkeypatch.setitem(sys.modules, "run_agent", run_agent_stub)

    monkeypatch.setattr(s, "_prepare_job_prompt",
                        lambda job, job_id, job_name, extra_prompt, cancel_event: (None, "PROMPT"))
    monkeypatch.setattr(s, "_reload_dotenv_and_publish_delivery_target", lambda job: None)
    monkeypatch.setattr(s, "_load_cron_job_config", lambda job, job_id, job_name: _FakeJobConfig())
    monkeypatch.setattr(s, "_resolve_cron_agent_setup", lambda job, job_id, job_name, jc: _FakeSetup())
    monkeypatch.setattr(s, "_open_cron_session_db", lambda job: None)
    monkeypatch.setattr(s, "_construct_cron_agent", lambda *a, **kw: object())
    monkeypatch.setattr(s, "_CronRunScope", _FakeRunScope)
    monkeypatch.setattr(s, "_write_usage_audit", lambda payload: None)
    monkeypatch.setattr(s, "_run_agent_with_watchdog", fake_watchdog)
    monkeypatch.setattr(cleanup, "finish_cron_run", lambda *a, **kw: None)
    monkeypatch.setattr(session_cron, "current_execution",
                        lambda: ("authority", "sess-1", "cp-job", "exec-1"))
    monkeypatch.setattr(s, "mark_execution_running", lambda _execution_id: {})


def _patch_delivery_spies(monkeypatch, calls, delivered, marked):
    def fake_save(jid, out):
        calls.append(("save", out))
        return f"/tmp/{jid}.txt"

    def fake_enqueue(execution_id, job, content, **kwargs):
        calls.append(("enqueue", content))
        delivered.append(content)
        return {"status": "pending"}

    def fake_mark(jid, ok, err=None, **_kw):
        calls.append(("mark", ok))
        marked.append((jid, ok, err))

    monkeypatch.setattr(s, "save_job_output", fake_save)
    monkeypatch.setattr("cron.delivery_queue.enqueue", fake_enqueue)
    monkeypatch.setattr(s, "mark_job_run", fake_mark)


@pytest.fixture
def delivery_recorder(monkeypatch):
    calls, delivered, marked = [], [], []
    _patch_delivery_spies(monkeypatch, calls, delivered, marked)
    return calls, delivered, marked


def test_content_policy_refusal_retried_and_delivered_once(monkeypatch, delivery_recorder):
    """A refusal that passes on the immediate re-run delivers exactly once, and
    only the successful attempt's output is saved or delivered."""
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    attempts = []
    _patch_run_body(monkeypatch, [_refusal_result(), _success_result()], attempts)
    calls, delivered, marked = delivery_recorder

    ok = s.run_one_job({"id": "cp-job", "name": "cp", "deliver": "telegram",
                        "execution_id": "exec-1"})

    assert ok is True
    assert attempts == [1, 2]  # refusal re-ran once
    saves = [c for c in calls if c[0] == "save"]
    enqueues = [c for c in calls if c[0] == "enqueue"]
    marks = [c for c in calls if c[0] == "mark"]
    assert len(saves) == len(enqueues) == len(marks) == 1  # no double delivery
    assert "(FAILED)" not in saves[0][1]  # intermediate attempt saved nothing
    assert delivered == ["REPORT-OK"]  # final attempt's output only
    assert marked == [("cp-job", True, None)]


def test_content_policy_refusal_exhaustion_keeps_failure_semantics(
        monkeypatch, delivery_recorder):
    """After the bounded attempts the fire fails exactly like before: one
    (FAILED) output, one failure notice, and the original ledger error text."""
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    attempts = []
    _patch_run_body(monkeypatch, [_refusal_result()], attempts)
    calls, delivered, marked = delivery_recorder

    ok = s.run_one_job({"id": "cp-job", "name": "cp", "deliver": "telegram",
                        "execution_id": "exec-1"})

    assert ok is True
    assert attempts == [1, 2, 3]  # hard ceiling: 1 initial + 2 retries
    saves = [c for c in calls if c[0] == "save"]
    marks = [c for c in calls if c[0] == "mark"]
    assert len(saves) == 1 and len([c for c in calls if c[0] == "enqueue"]) == 1
    assert len(marks) == 1
    assert marked[0][1] is False
    # Byte-identical to the pre-retry failure text in executions.db.
    assert marked[0][2] == (
        "RuntimeError: content_policy_blocked: The request was rejected because "
        "it was considered high risk")
    assert "(FAILED)" in saves[0][1] and "PROMPT" in saves[0][1]
    assert "content_policy_blocked" in delivered[0]  # failure notice names the cause


def test_other_failure_is_not_retried(monkeypatch, delivery_recorder):
    """Only the content-policy class gets a second chance: any other failure
    keeps today's single-attempt fail-fast."""
    monkeypatch.setenv(cpr.CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, "0")
    attempts = []
    _patch_run_body(monkeypatch, [_failure_result("rate_limit: HTTP 429")], attempts)
    calls, _delivered, marked = delivery_recorder

    ok = s.run_one_job({"id": "cp-job", "name": "cp", "deliver": "telegram",
                        "execution_id": "exec-1"})

    assert ok is True
    assert attempts == [1]  # no retry
    marks = [c for c in calls if c[0] == "mark"]
    assert len(marks) == 1 and marked[0][1] is False
    assert marked[0][2] == "RuntimeError: rate_limit: HTTP 429"
