"""In-process Prometheus-style metrics.

A tiny dependency-free implementation rendered as Prometheus text exposition. This holds
the API's *own* signals: events_ingested_total (the API is the only producer) and the
request-latency histogram. Cross-process counters that the worker produces
(events_processed_total, duplicate_events_total) are passed into render() from DynamoDB
(see app.storage.read_counters) so a single /metrics endpoint reports all four.
"""

from __future__ import annotations

import threading

# Default histogram buckets in seconds (typical web latency spread).
_LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)


class Metrics:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        # In-process counters produced by the API itself.
        self.counters: dict[str, float] = {"events_ingested_total": 0.0}
        self._hist_counts = [0] * len(_LATENCY_BUCKETS)
        self._hist_sum = 0.0
        self._hist_total = 0

    def inc(self, name: str, amount: float = 1.0) -> None:
        with self._lock:
            self.counters[name] = self.counters.get(name, 0.0) + amount

    def observe_latency(self, seconds: float) -> None:
        with self._lock:
            self._hist_sum += seconds
            self._hist_total += 1
            for i, bound in enumerate(_LATENCY_BUCKETS):
                if seconds <= bound:
                    self._hist_counts[i] += 1

    def render(self, extra_counters: dict | None = None) -> str:
        """Render exposition. extra_counters (e.g. worker counts from DynamoDB) are
        merged with the API's in-process counters so /metrics reports the full set."""
        with self._lock:
            counters = {**self.counters, **(extra_counters or {})}
            lines: list[str] = []
            for name, value in counters.items():
                lines.append(f"# TYPE {name} counter")
                lines.append(f"{name} {value}")

            lines.append("# TYPE request_latency_seconds histogram")
            cumulative = 0
            for i, bound in enumerate(_LATENCY_BUCKETS):
                cumulative += self._hist_counts[i]
                lines.append(
                    f'request_latency_seconds_bucket{{le="{bound}"}} {cumulative}'
                )
            lines.append(
                f'request_latency_seconds_bucket{{le="+Inf"}} {self._hist_total}'
            )
            lines.append(f"request_latency_seconds_sum {self._hist_sum}")
            lines.append(f"request_latency_seconds_count {self._hist_total}")
            return "\n".join(lines) + "\n"


# Process-wide singleton.
METRICS = Metrics()
