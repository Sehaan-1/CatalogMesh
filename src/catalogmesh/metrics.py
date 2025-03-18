"""Minimal Prometheus text-format metrics — counters, histograms, gauges.

Hand-rolled on purpose (My Planning 011): the platform needs exactly four
instruments with deterministic, byte-stable exposition for tests, and no
scrape-server coupling. Single-process semantics: asyncio is single-threaded,
so plain dict updates are safe; multi-process deployments would swap this
module for a real client library without touching call sites.
"""

from typing import TypeVar


def _escape_help(text: str) -> str:
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _render_labels(names: tuple[str, ...], values: tuple[str, ...]) -> str:
    if not names:
        return ""
    pairs = ",".join(
        f'{name}="{_escape_label_value(value)}"' for name, value in zip(names, values, strict=True)
    )
    return "{" + pairs + "}"


class Counter:
    """Monotonically increasing count, optionally labeled."""

    def __init__(self, name: str, help_text: str, *, label_names: tuple[str, ...] = ()) -> None:
        self.name = name
        self.help_text = help_text
        self.label_names = label_names
        self._values: dict[tuple[str, ...], float] = {}
        if not label_names:
            self._values[()] = 0.0

    def inc(self, *label_values: str, amount: float = 1.0) -> None:
        if len(label_values) != len(self.label_names):
            raise ValueError(f"{self.name} expects labels {self.label_names}, got {label_values}")
        self._values[label_values] = self._values.get(label_values, 0.0) + amount

    def value(self, *label_values: str) -> float:
        return self._values.get(label_values, 0.0)

    def total(self) -> float:
        """Sum across all label combinations."""
        return sum(self._values.values())

    def render(self) -> list[str]:
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} counter",
        ]
        for labels in sorted(self._values):
            suffix = _render_labels(self.label_names, labels)
            lines.append(f"{self.name}{suffix} {self._values[labels]}")
        return lines


class Gauge:
    """Point-in-time value (set, not incremented)."""

    def __init__(self, name: str, help_text: str) -> None:
        self.name = name
        self.help_text = help_text
        self._value: float | None = None

    def set(self, value: float) -> None:
        self._value = float(value)

    @property
    def value(self) -> float | None:
        return self._value

    def render(self) -> list[str]:
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} gauge",
        ]
        if self._value is not None:
            lines.append(f"{self.name} {self._value}")
        return lines


class Histogram:
    """Cumulative-bucket histogram; buckets are upper bounds (le)."""

    def __init__(
        self,
        name: str,
        help_text: str,
        *,
        buckets: tuple[float, ...] = (0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 60.0),
    ) -> None:
        if list(buckets) != sorted(buckets):
            raise ValueError("buckets must be sorted ascending")
        self.name = name
        self.help_text = help_text
        self.buckets = buckets
        self._bucket_counts = [0 for _ in buckets]
        self._sum = 0.0
        self._count = 0

    def observe(self, value: float) -> None:
        self._sum += value
        self._count += 1
        for index, bound in enumerate(self.buckets):
            if value <= bound:
                self._bucket_counts[index] += 1
                return
        # above the last bound: counted only in _sum/_count (+Inf)

    @property
    def count(self) -> int:
        return self._count

    def render(self) -> list[str]:
        lines = [
            f"# HELP {self.name} {_escape_help(self.help_text)}",
            f"# TYPE {self.name} histogram",
        ]
        cumulative = 0
        for bound, hits in zip(self.buckets, self._bucket_counts, strict=True):
            cumulative += hits
            lines.append(f'{self.name}_bucket{{le="{bound}"}} {cumulative}')
        lines.append(f'{self.name}_bucket{{le="+Inf"}} {self._count}')
        lines.append(f"{self.name}_sum {self._sum}")
        lines.append(f"{self.name}_count {self._count}")
        return lines


InstrumentT = TypeVar("InstrumentT", Counter, Gauge, Histogram)


class MetricsRegistry:
    """Ordered set of instruments rendered as one exposition payload."""

    def __init__(self) -> None:
        self._instruments: list[Counter | Gauge | Histogram] = []

    def register(self, instrument: InstrumentT) -> InstrumentT:
        self._instruments.append(instrument)
        return instrument

    def render(self) -> str:
        lines: list[str] = []
        for instrument in self._instruments:
            lines.extend(instrument.render())
        return "\n".join(lines) + "\n"


REGISTRY = MetricsRegistry()

INGESTION_LAG_SECONDS = REGISTRY.register(
    Histogram(
        "ingestion_lag_seconds",
        "Seconds from payload receipt to worker processing start.",
    )
)
DLQ_RATE_BY_ERROR_TYPE = REGISTRY.register(
    Counter(
        "dlq_rate_by_error_type",
        "DLQ records written, by error type (rate() derives the speed).",
        label_names=("error_type",),
    )
)
CIRCUIT_BREAKER_TRIPS_TOTAL = REGISTRY.register(
    Counter(
        "circuit_breaker_trips_total",
        "Blast-radius policy trips that blocked a publish.",
    )
)
CATALOG_FRESHNESS_P95_SECONDS = REGISTRY.register(
    Gauge(
        "catalog_freshness_p95_seconds",
        "p95 age of live catalog rows, seconds (computed at scrape time).",
    )
)


def reset_for_tests() -> None:
    """Zero every instrument — used by tests that assert absolute values."""
    for instrument in REGISTRY._instruments:  # noqa: SLF001 — test seam
        if isinstance(instrument, Counter):
            instrument._values.clear()  # noqa: SLF001
            if not instrument.label_names:
                instrument._values[()] = 0.0  # noqa: SLF001
        elif isinstance(instrument, Gauge):
            instrument._value = None  # noqa: SLF001
        else:
            instrument._bucket_counts = [0 for _ in instrument.buckets]  # noqa: SLF001
            instrument._sum = 0.0  # noqa: SLF001
            instrument._count = 0  # noqa: SLF001


__all__ = [
    "CIRCUIT_BREAKER_TRIPS_TOTAL",
    "DLQ_RATE_BY_ERROR_TYPE",
    "CATALOG_FRESHNESS_P95_SECONDS",
    "INGESTION_LAG_SECONDS",
    "REGISTRY",
    "Counter",
    "Gauge",
    "Histogram",
    "MetricsRegistry",
    "reset_for_tests",
]
