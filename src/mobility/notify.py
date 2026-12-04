"""Alerting: post to a Slack incoming webhook when configured, always log."""

from __future__ import annotations

import os

import requests

from mobility.logging_utils import get_logger, kv

log = get_logger(__name__)

_ICONS = {"info": ":information_source:", "warning": ":warning:", "critical": ":rotating_light:"}


def send_alert(title: str, body: str, severity: str = "warning") -> bool:
    log.warning(title, extra=kv(alert=True, severity=severity, body=body))
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        return False
    text = f"{_ICONS.get(severity, '')} *{title}*\n{body}"
    try:
        requests.post(webhook, json={"text": text}, timeout=10).raise_for_status()
        return True
    except requests.RequestException as exc:
        log.error("Failed to deliver Slack alert", extra=kv(error=str(exc)))
        return False
