"""SLA YAML 로더."""
from __future__ import annotations

import re
from datetime import timedelta
from pathlib import Path

import yaml

from .rules import JobSla

_UNITS = {"m": "minutes", "h": "hours", "d": "days"}


def parse_duration(text: str) -> timedelta:
    m = re.fullmatch(r"(\d+)([mhd])", str(text).strip())
    if not m:
        raise ValueError(f"invalid duration: {text!r}")
    return timedelta(**{_UNITS[m.group(2)]: int(m.group(1))})


def load_sla(path: str | Path) -> dict[str, list[JobSla]]:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    out: dict[str, list[JobSla]] = {}
    for source, jobs in data.items():
        out[source] = []
        for name, cfg in jobs.items():
            extra = {k: v for k, v in cfg.items() if k not in ("period", "timeout")}
            out[source].append(JobSla(name=name, period=parse_duration(cfg["period"]),
                                      timeout=parse_duration(cfg["timeout"]), **extra))
    return out
