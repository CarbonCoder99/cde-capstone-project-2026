"""Simple, consistent logging for every module.

Logs go to stdout, which Airflow saves as the task log and Docker captures as container
output. Rules we follow everywhere:
  - log the start and end of each extract/load with source, table, rows, batch id
  - use log.exception(...) inside `except` blocks so the traceback is kept
  - never log credentials or personal data (emails, phone numbers, names)
"""
import logging
import os
import sys

_FORMAT = "%(asctime)s %(levelname)s %(name)s | %(message)s"


def get_logger(name: str) -> logging.Logger:
    root = logging.getLogger()
    # Only configure if nobody has yet; Airflow installs its own handlers and we keep them.
    if not root.handlers:
        logging.basicConfig(
            stream=sys.stdout,
            level=os.getenv("LOG_LEVEL", "INFO").upper(),
            format=_FORMAT,
        )
    return logging.getLogger(name)