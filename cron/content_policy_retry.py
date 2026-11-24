"""Bounded retry for per-request content-policy refusals in cron runs.

A provider safety filter can reject a request probabilistically per-request: the
identical prompt immediately re-sent usually passes (observed on this deployment:
alfred-awakening hourly fires refused at the first API call that succeed on a
manual ``hermes cron run``). Booking one refusal as terminal amplifies a single
unlucky request into the loss of an entire scheduled shift — zero output, zero
delivery. This module gives the cron execution layer a bounded second chance for
THAT error class only.

The four invariants (everything else may flex, these may not):

- Bounded: at most ``CONTENT_POLICY_MAX_ATTEMPTS`` total attempts (1 initial +
  2 retries), spaced by ``CONTENT_POLICY_RETRY_DELAY_SECONDS``. No unbounded
  loops: a persistently refused prompt still terminates within the fire's
  scheduling window (2 x 45s of wait, plus the attempts themselves).
- Refusal-only: a retry happens strictly when the failure is a content-policy
  refusal (``content_policy_blocked`` typed verdict, or the refusal signatures
  ``finish_reason=content_filter`` / ``Model declined to respond`` in the error
  text). Every other failure keeps today's fail-fast semantics untouched.
- No double delivery: the seam sits around the conversation call INSIDE the
  run body, while save/output/delivery/mark all run once downstream of it from
  the FINAL attempt's outcome. Intermediate attempts raise out of the seam and
  their artifacts are never returned, saved or delivered — a retried fire still
  produces exactly one output file and one delivery.
- Final failure semantics unchanged: when the attempts are exhausted the LAST
  original exception is re-raised as-is (bare ``raise`` — never wrapped), so
  ``error_type_name(e) + str(e)`` renders the exact same
  ``RuntimeError: content_policy_blocked: ...`` text in the executions ledger,
  the ``(FAILED)`` dump, and the delivered failure notice.

Why whole-request retries at the cron seam (and not in the conversation loop):
the refusal verdicts are produced at the turn level as terminal failed results
(``agent/turn_recovery.py`` and ``agent/turn_truncation.py`` deliberately do not
retry a deterministic-per-conversation block), but the block is only
deterministic for an unchanged *conversation* — as a *request* event it is
probabilistic. Re-running the request from the cron seam keeps the change scoped
to cron (interactive surfaces keep their single-shot refusal UX), and the
conversation loop's own contracts (role alternation, prompt caching, refused-turn
cleanup) stay exactly as they are: each retry is a brand-new ``run_conversation``
call whose message list is rebuilt from scratch.

Attempts and spacing are named constants with optional environment overrides so
a deployment can tune them without a code change.
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any, Callable, Optional

# Total attempts per fire (initial + retries). 3 is deliberate: the first retry
# already recovers most probabilistic refusals and the second covers the observed
# clustered refusals, while each extra attempt would hold the dispatch slot, the
# fire claim and the operator's patience for another delay + full run without
# materially improving recovery odds.
CONTENT_POLICY_MAX_ATTEMPTS = 3
# Spacing between attempts. The filter's verdict decorrelates with time (the same
# request often passes seconds later), and ~45s also stops back-to-back identical
# payload bursts from looking like a retry storm at the provider.
CONTENT_POLICY_RETRY_DELAY_SECONDS = 45.0

# Optional per-deployment knobs (absent/unparseable -> the constants above).
CONTENT_POLICY_MAX_ATTEMPTS_ENV = "HERMES_CRON_CONTENT_POLICY_MAX_ATTEMPTS"
CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV = "HERMES_CRON_CONTENT_POLICY_RETRY_DELAY_SECONDS"

# The refusal signatures as they surface in cron failure text. The typed verdict
# stamped by the conversation loop (``content_policy_blocked: <detail>``) leads;
# the other two are the HTTP-200 refusal flavor's log/error wording
# (``finish_reason=content_filter`` / "Model declined to respond"). Lower-case:
# matching is case-insensitive substring.
_CONTENT_POLICY_REFUSAL_SIGNATURES = (
    "content_policy_blocked",
    "finish_reason=content_filter",
    "model declined to respond",
)

# Polling slice for the interruptible wait: fine enough that a cancel or claim
# loss is honored quickly, coarse enough to stay a no-op in CPU terms.
_WAIT_POLL_SECONDS = 1.0


def is_content_policy_refusal(error: Any = None, result: Any = None) -> bool:
    """True when a run failure is a provider content-policy refusal.

    ``result`` is the conversation loop's result envelope (its ``failure_reason``
    field carries the classifier's typed verdict); ``error`` is the failure text.
    Either view alone is sufficient — the text view is the one the cron layer
    reliably has (it only sees ``str(exc)`` once the error crossed the
    ``_final_response_from_result`` RuntimeError seam).
    """
    if isinstance(result, dict) and result.get("failure_reason") == "content_policy_blocked":
        return True
    if not error:
        return False
    text = str(error).lower()
    return any(signature in text for signature in _CONTENT_POLICY_REFUSAL_SIGNATURES)


def _env_number(name: str, default, cast, minimum):
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        value = cast(str(raw).strip())
    except (TypeError, ValueError):
        return default
    return max(minimum, value)


def max_attempts() -> int:
    """Total attempts per fire (>= 1)."""
    return int(_env_number(CONTENT_POLICY_MAX_ATTEMPTS_ENV, CONTENT_POLICY_MAX_ATTEMPTS, int, 1))


def retry_delay_seconds() -> float:
    """Seconds between attempts (>= 0)."""
    return float(_env_number(
        CONTENT_POLICY_RETRY_DELAY_SECONDS_ENV, CONTENT_POLICY_RETRY_DELAY_SECONDS, float, 0.0))


def wait_before_retry(delay: float, cancel_event: Any = None) -> bool:
    """Sleep ``delay`` seconds in small slices; False when a cancel/claim-loss
    arrived first (the caller then stops retrying and records the failure)."""
    deadline = time.monotonic() + max(0.0, delay)
    while True:
        if cancel_event is not None and getattr(cancel_event, "is_set", lambda: False)():
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return True
        time.sleep(min(_WAIT_POLL_SECONDS, remaining))


def run_with_content_policy_retry(
    attempt: Callable[[int], Any], *, cancel_event: Any = None,
    log: Optional[logging.Logger] = None, job_id: str = "",
) -> Any:
    """Run ``attempt(attempt_no)`` (1-based), retrying content-policy refusals only.

    Returns the first successful attempt's value. Intermediate attempts never
    surface: the loop simply calls again, so the caller holds exactly one outcome
    to save and deliver — the structural anti-double-delivery guarantee.

    On a non-refusal failure, on exhaustion, or when a cancel arrives during the
    wait, the LAST original exception is re-raised untouched (bare ``raise``) so
    downstream failure bookkeeping sees the exact error it saw before this
    retry existed.
    """
    log = log if log is not None else logging.getLogger(__name__)
    attempts = max_attempts()
    delay = retry_delay_seconds()
    for attempt_no in range(1, attempts + 1):
        try:
            return attempt(attempt_no)
        except Exception as exc:
            if not is_content_policy_refusal(exc, getattr(exc, "cron_run_result", None)):
                raise
            if attempt_no >= attempts:
                log.warning(
                    "Job '%s': content-policy refusal persisted after %d attempts; "
                    "recording the failure without further retries", job_id, attempts)
                raise
            log.warning(
                "Job '%s': content-policy refusal on attempt %d/%d (per-request provider "
                "filter); retrying in %.0fs", job_id, attempt_no, attempts, delay)
            if not wait_before_retry(delay, cancel_event):
                log.warning(
                    "Job '%s': cancellation arrived during the content-policy retry wait; "
                    "recording the refusal without further attempts", job_id)
                raise
    raise AssertionError("unreachable: the attempt loop always returns or raises")
