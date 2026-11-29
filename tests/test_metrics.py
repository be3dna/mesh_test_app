import math

import pytest

from metrics import Metrics, describe


def test_empty_and_single():
    assert describe([]) == dict(
        count=0, min=None, max=None, mean=None, median=None, stddev=None, p95=None
    )
    assert describe([7])["stddev"] == 0
    assert describe([7])["p95"] == 7
    assert describe([math.nan, math.inf])["count"] == 0


def test_distribution():
    result = describe([1, 2, 3, 4, 5])
    assert result["min"] == 1
    assert result["max"] == 5
    assert result["mean"] == result["median"] == 3
    assert result["stddev"] == pytest.approx(math.sqrt(2))
    assert result["p95"] == pytest.approx(4.8)


def test_summary_ratio():
    metrics = Metrics()
    assert metrics.summary("session", "node")["echo_success_ratio"] is None
    metrics.counters.update(requests_sent=4, successful_responses=3, late_responses=1)
    result = metrics.summary("session", "node", pending=2)
    assert result["echo_success_ratio"] == 0.75
    assert result["pending"] == 2
    assert result["duration_sec"] >= 0


def test_unavailable_sensor_has_empty_distribution():
    metrics = Metrics()
    metrics.observe("system.cpu_temperature_c", None)
    assert (
        metrics.summary("session", "node")["distributions"]["system.cpu_temperature_c"][
            "count"
        ]
        == 0
    )
