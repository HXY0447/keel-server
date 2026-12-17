"""Metric snapshots: the unit of exchange between workers and the master.

A snapshot is deliberately a plain data structure with no behaviour: it is what
one process *saw*, and merging two of them must be a pure function so the
multi-process aggregation can be tested without sockets or processes.

Three shapes matter:

* ``counter``   - a monotonically increasing absolute value. Summing across
  processes is correct, and summing across *generations* of the same worker is
  what keeps ``rate()`` sane after a restart (see ``metrics_hub``).
* ``gauge``     - a point-in-time value. Only live workers contribute; a dead
  worker's last reading is a lie and must be dropped.
* ``histogram`` - bucket counts are cumulative and additive, which is the only
  reason quantiles can be computed after the fact. Quantiles themselves are
  never stored.

Wire format (JSON, short keys because this travels over a pipe on every scrape):

    {"n": name, "k": kind, "h": help, "l": [labelnames], "b": [bucket edges],
     "s": [[label values..., value], ...]}          # counter / gauge
     "s": [[label values..., count, sum, b0, b1, ...], ...]   # histogram
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

__all__ = [
    "Family",
    "MetricMeta",
    "Snapshot",
    "decode_snapshot",
    "encode_snapshot",
    "render_prometheus",
]

COUNTER = "counter"
GAUGE = "gauge"
HISTOGRAM = "histogram"


@dataclass(frozen=True, slots=True)
class MetricMeta:
    name: str
    kind: str
    help: str = ""
    labelnames: tuple[str, ...] = ()
    buckets: tuple[float, ...] = ()


@dataclass(slots=True)
class Family:
    meta: MetricMeta
    #: Label values (in ``meta.labelnames`` order) -> value or histogram row.
    samples: dict[tuple[str, ...], Any] = field(default_factory=dict)

    @property
    def name(self) -> str:
        return self.meta.name

    @property
    def kind(self) -> str:
        return self.meta.kind

    def copy(self) -> "Family":
        return Family(
            self.meta,
            {k: (list(v) if isinstance(v, list) else v) for k, v in self.samples.items()},
        )


@dataclass(slots=True)
class Snapshot:
    families: dict[str, Family] = field(default_factory=dict)
    #: Families dropped because the encoded payload would not fit one frame.
    truncated: bool = False
    #: Series collapsed into ``__other__`` by the cardinality budget.
    overflowed: int = 0

    def copy(self) -> "Snapshot":
        return Snapshot(
            {name: family.copy() for name, family in self.families.items()},
            self.truncated,
            self.overflowed,
        )

    def meta(self) -> dict[str, MetricMeta]:
        return {name: family.meta for name, family in self.families.items()}


# ---------------------------------------------------------------------------
# serialisation
# ---------------------------------------------------------------------------
def encode_snapshot(snapshot: Snapshot) -> dict[str, Any]:
    families = []
    for family in snapshot.families.values():
        meta = family.meta
        rows = []
        for labels, value in family.samples.items():
            if meta.kind == HISTOGRAM:
                rows.append(list(labels) + list(value))
            else:
                rows.append(list(labels) + [value])
        families.append(
            {
                "n": meta.name,
                "k": meta.kind,
                "h": meta.help,
                "l": list(meta.labelnames),
                "b": list(meta.buckets),
                "s": rows,
            }
        )
    return {"f": families, "t": snapshot.truncated, "o": snapshot.overflowed}


def decode_snapshot(payload: dict[str, Any]) -> Snapshot:
    snapshot = Snapshot(truncated=bool(payload.get("t")), overflowed=int(payload.get("o", 0)))
    for raw in payload.get("f", ()):
        meta = MetricMeta(
            name=raw["n"],
            kind=raw["k"],
            help=raw.get("h", ""),
            labelnames=tuple(raw.get("l", ())),
            buckets=tuple(raw.get("b", ())),
        )
        width = len(meta.labelnames)
        samples: dict[tuple[str, ...], Any] = {}
        for row in raw.get("s", ()):
            labels = tuple(row[:width])
            values = row[width:]
            samples[labels] = list(values) if meta.kind == HISTOGRAM else float(values[0])
        snapshot.families[meta.name] = Family(meta, samples)
    return snapshot


# ---------------------------------------------------------------------------
# rendering
# ---------------------------------------------------------------------------
def render_prometheus(snapshot: Snapshot) -> str:
    lines: list[str] = []
    for family in snapshot.families.values():
        meta = family.meta
        if meta.help:
            lines.append(f"# HELP {meta.name} {meta.help}")
        lines.append(f"# TYPE {meta.name} {meta.kind}")
        if meta.kind == HISTOGRAM:
            for labels, row in family.samples.items():
                count, total = row[0], row[1]
                buckets = row[2:]
                for edge, cumulative in zip(meta.buckets, buckets):
                    lines.append(
                        _line(meta.name + "_bucket", meta.labelnames, labels, cumulative, le=_fmt(edge))
                    )
                lines.append(
                    _line(meta.name + "_bucket", meta.labelnames, labels, count, le="+Inf")
                )
                lines.append(_line(meta.name + "_sum", meta.labelnames, labels, total))
                lines.append(_line(meta.name + "_count", meta.labelnames, labels, count))
            continue
        for labels, value in family.samples.items():
            lines.append(_line(meta.name, meta.labelnames, labels, value))
    return "\n".join(lines) + ("\n" if lines else "")


def _line(name: str, labelnames: Sequence[str], labels: Sequence[str], value: float, **extra: str) -> str:
    parts = [f'{n}="{_escape(v)}"' for n, v in zip(labelnames, labels)]
    parts.extend(f'{k}="{_escape(v)}"' for k, v in extra.items())
    suffix = "{" + ",".join(parts) + "}" if parts else ""
    return f"{name}{suffix} {_fmt(value)}"


def _fmt(value: float) -> str:
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return repr(value) if not isinstance(value, int) else str(value)


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def iter_series(snapshot: Snapshot) -> Iterable[tuple[str, tuple[str, ...]]]:
    for family in snapshot.families.values():
        for labels in family.samples:
            yield family.meta.name, labels
