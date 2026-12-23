"""Failure alerts: always a log line, and a webhook post when one is configured.

Airflow calls the DAG's failure callback when a task has failed for the last
time (all retries used). The callback (dags/_shared.py) collects the facts and
calls `send_alert`. The webhook body is `{"text": ...}`, the format Slack
incoming webhooks and many chat tools accept.

Two rules:
- An alert must never raise. A broken webhook must not hide the original
  failure or crash the callback, so every error here is logged and swallowed.
- The webhook URL is a secret (whoever has it can post to the channel), so it
  comes from an Airflow Variable, is never logged, and is not in git.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import requests

log = logging.getLogger(__name__)

# A webhook that hangs must not keep the callback running.
WEBHOOK_TIMEOUT_SECONDS = 10
# Error text is cut so one huge exception message cannot flood a chat channel.
MAX_ERROR_CHARS = 500

Poster = Callable[..., Any]


@dataclass(frozen=True)
class Failure:
    """What failed, as reported by Airflow's callback context."""

    dag_id: str
    task_id: str
    run_id: str
    try_number: int
    error: str
    log_url: str = ""


def format_alert(failure: Failure) -> str:
    """One readable message: what failed, which run, after how many tries, why."""
    error = (
        failure.error
        if len(failure.error) <= MAX_ERROR_CHARS
        else (failure.error[: MAX_ERROR_CHARS - 3] + "...")
    )
    lines = [
        f"[auth-events-pipeline] task failed: {failure.dag_id}.{failure.task_id}",
        f"run: {failure.run_id} (try {failure.try_number})",
        f"error: {error}",
    ]
    if failure.log_url:
        lines.append(f"logs: {failure.log_url}")
    return "\n".join(lines)


def send_alert(text: str, webhook_url: str = "", post: Poster = requests.post) -> bool:
    """Log the alert; post it to `webhook_url` if set. True if the post succeeded.

    `post` is injectable so tests use a fake instead of the network.
    """
    log.error("ALERT %s", text)
    if not webhook_url:
        return False
    try:
        response = post(webhook_url, json={"text": text}, timeout=WEBHOOK_TIMEOUT_SECONDS)
        response.raise_for_status()
    except Exception as error:  # broad on purpose: an alert must never raise
        # Log the error type only: the message of a requests error can contain the URL.
        log.error("alert webhook failed: %s", type(error).__name__)
        return False
    return True
