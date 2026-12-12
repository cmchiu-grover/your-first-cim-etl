"""Environment / path configuration.

The ``env`` parameter (dev|prod) selects a schema-like namespace, mirroring
how the same Databricks job writes to a dev schema while testing and to the
prod schema after merge:

    data/<env>/source/   simulated MES-like source extracts
    data/<env>/bronze/   Delta tables, raw append
    data/<env>/silver/   Delta tables, cleaned + conformed
    data/<env>/gold/     Delta tables, published aggregates
    data/<env>/dq/       data-quality reports (JSON)
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Config:
    env: str = "dev"
    data_root: Path = Path(os.environ.get("ETL_DATA_ROOT", "data"))

    def __post_init__(self):
        if self.env not in ("dev", "prod"):
            raise ValueError(f"env must be dev|prod, got {self.env!r}")

    @property
    def base(self) -> Path:
        return self.data_root / self.env

    def layer(self, name: str) -> Path:
        return self.base / name

    def table(self, layer: str, name: str) -> Path:
        return self.base / layer / name
