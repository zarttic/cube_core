"""Keep short bearer capabilities and projected identity tokens out of SDK logs."""

from __future__ import annotations

import logging


class _RejectPostprocessSecrets(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage().lower()
        return not any(marker in message for marker in (
            "cube_postprocess_input_url", "cube_postprocess_result_url",
            "x-amz-signature=", "x-amz-security-token=", "webidentitytoken=",
        ))


_FILTER = _RejectPostprocessSecrets()


def protect_postprocess_sdk_logs() -> None:
    # Pinned Ray dashboard SDK logs the *entire* request JSON at DEBUG.
    # SDK request loggers are process-global; rejecting just these records
    # also remains safe if the deployment explicitly enables DEBUG.
    for name in (
        "ray.dashboard.modules.dashboard_sdk",
        "ray.dashboard.modules.job.sdk",
        "urllib3.connectionpool",
    ):
        logging.getLogger(name).addFilter(_FILTER)
