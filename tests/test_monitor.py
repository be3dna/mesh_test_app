from types import SimpleNamespace

import psutil

from monitor import Monitor


def test_missing_sensors_and_unavailable_process_memory(tmp_path, monkeypatch):
    monitor = Monitor(tmp_path)
    monkeypatch.setattr(monitor, "_temperature", lambda: None)
    monkeypatch.setattr(psutil, "cpu_percent", lambda **kw: 12.5)
    monkeypatch.setattr(
        psutil, "virtual_memory", lambda: SimpleNamespace(used=1024, percent=25)
    )
    monkeypatch.setattr(psutil, "disk_usage", lambda path: SimpleNamespace(free=4096))

    def unavailable():
        raise psutil.AccessDenied()

    monkeypatch.setattr(monitor.process, "memory_info", unavailable)
    sample = monitor.sample()
    assert sample["cpu_temperature_c"] is None
    assert sample["process_rss_bytes"] is None
    assert sample["cpu_percent"] == 12.5
    assert sample["memory_used_bytes"] == 1024
    assert sample["disk_free_bytes"] == 4096
    assert sample["uptime_sec"] >= 0
