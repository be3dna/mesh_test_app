"""Population standard deviation and linearly interpolated percentiles."""

import math
import statistics
import time
from collections import Counter, defaultdict
from collections.abc import Iterable

from transports.base import utc_now


def describe(values: Iterable[float]) -> dict:
    data = sorted(float(value) for value in values if math.isfinite(value))
    if not data:
        return dict(
            count=0, min=None, max=None, mean=None, median=None, stddev=None, p95=None
        )
    position = (len(data) - 1) * 0.95
    lower, upper = math.floor(position), math.ceil(position)
    p95 = data[lower] + (data[upper] - data[lower]) * (position - lower)
    return dict(
        count=len(data),
        min=data[0],
        max=data[-1],
        mean=statistics.fmean(data),
        median=statistics.median(data),
        stddev=statistics.pstdev(data),
        p95=p95,
    )


class Metrics:
    def __init__(self) -> None:
        self.started_at = utc_now()
        self.started_ns = time.monotonic_ns()
        self.ended_ns: int | None = None
        self.counters: Counter = Counter(
            {
                key: 0
                for key in (
                    "requests_sent",
                    "requests_received",
                    "responses_sent",
                    "unique_responses",
                    "successful_responses",
                    "timeouts",
                    "duplicates",
                    "late_responses",
                    "errors",
                    "incomplete",
                    "tx_application_bytes",
                    "rx_application_bytes",
                    "tx_payload_bytes",
                    "rx_payload_bytes",
                )
            }
        )
        self.samples: dict[str, list[float]] = defaultdict(list)
        for name in (
            "rtt_ms",
            "late_rtt_ms",
            "rssi_dbm",
            "snr_db",
            "signal_quality",
            "hops",
        ):
            self.samples[name] = []

    def observe(self, name: str, value: float | None) -> None:
        samples = self.samples[name]
        if value is not None and math.isfinite(value):
            samples.append(value)

    def summary(self, session_id: str, node_id: str, pending: int = 0) -> dict:
        sent = self.counters["requests_sent"]
        return {
            "session_id": session_id,
            "node_id": node_id,
            "started_at": self.started_at,
            "updated_at": utc_now(),
            "duration_sec": ((self.ended_ns or time.monotonic_ns()) - self.started_ns)
            / 1e9,
            **self.counters,
            "pending": pending,
            "echo_success_ratio": self.counters["successful_responses"] / sent
            if sent
            else None,
            "distributions": {
                key: describe(values) for key, values in sorted(self.samples.items())
            },
        }
