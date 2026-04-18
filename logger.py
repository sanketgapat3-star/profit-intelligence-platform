"""
utils/logger.py
---------------
Structured JSON logger for CloudWatch-compatible output.
"""

import json
import logging
import sys
from datetime import datetime, timezone


class StructuredLogger:
    """
    Emits structured JSON log lines.
    Compatible with AWS CloudWatch Logs Insights queries.

    Usage:
        logger = get_logger("profit_calculator")
        logger.info("Processing complete", rows=1_000_000, duration_sec=42.3)
    """

    def __init__(self, name: str):
        self.name = name
        self._logger = logging.getLogger(name)
        if not self._logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(handler)
        self._logger.setLevel(logging.INFO)

    def _emit(self, level: str, message: str, **kwargs):
        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": level,
            "logger": self.name,
            "message": message,
            **kwargs,
        }
        log_fn = getattr(self._logger, level.lower(), self._logger.info)
        log_fn(json.dumps(record))

    def info(self, message: str, **kwargs):
        self._emit("INFO", message, **kwargs)

    def warning(self, message: str, **kwargs):
        self._emit("WARNING", message, **kwargs)

    def error(self, message: str, **kwargs):
        self._emit("ERROR", message, **kwargs)

    def debug(self, message: str, **kwargs):
        self._emit("DEBUG", message, **kwargs)


def get_logger(name: str) -> StructuredLogger:
    return StructuredLogger(name)
