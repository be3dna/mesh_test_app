"""Linux resource sampling; unavailable sensors remain null."""

import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import psutil

from transports.base import utc_now

LOG = logging.getLogger(__name__)


class Monitor:
    def __init__(self, disk_path: Path) -> None:
        self.disk_path = disk_path
        self.process = psutil.Process()
        psutil.cpu_percent(interval=None)
        self.process.cpu_percent(interval=None)

    @staticmethod
    def _optional(probe: Callable[[], Any]) -> Any:
        try:
            return probe()
        except (OSError, psutil.Error, ValueError, AttributeError) as error:
            LOG.warning("Resource probe unavailable: %s", error)
            return None

    @staticmethod
    def _temperature() -> float | None:
        sensors = psutil.sensors_temperatures()
        for name in ("cpu_thermal", "cpu-thermal", "coretemp", "k10temp"):
            if sensors.get(name):
                return sensors[name][0].current
        path = Path("/sys/class/thermal/thermal_zone0/temp")
        if path.exists():
            return float(path.read_text().strip()) / 1000
        return None

    def sample(self) -> dict:
        return {
            "timestamp": utc_now(),
            "cpu_percent": self._optional(lambda: psutil.cpu_percent(interval=None)),
            "memory_used_bytes": self._optional(lambda: psutil.virtual_memory().used),
            "memory_percent": self._optional(lambda: psutil.virtual_memory().percent),
            "cpu_temperature_c": self._optional(self._temperature),
            "process_cpu_percent": self._optional(
                lambda: self.process.cpu_percent(interval=None)
            ),
            "process_rss_bytes": self._optional(lambda: self.process.memory_info().rss),
            "disk_free_bytes": self._optional(
                lambda: psutil.disk_usage(self.disk_path).free
            ),
            "uptime_sec": self._optional(
                lambda: max(0.0, time.time() - psutil.boot_time())
            ),
        }
