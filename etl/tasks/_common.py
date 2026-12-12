"""Shared CLI parsing for Databricks spark_python_task entry points."""
import argparse
from datetime import date

from ..config import Config


def parse_args() -> tuple[Config, date]:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    parser.add_argument("--date", default=date.today().isoformat())
    args = parser.parse_args()
    return Config(env=args.env), date.fromisoformat(args.date)
