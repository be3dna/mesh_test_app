"""Incremental CSV logs and atomic JSON snapshots."""

import csv
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import TextIO
from uuid import uuid4

PACKET_FIELDS = (
    "timestamp",
    "session_id",
    "node_id",
    "peer_id",
    "direction",
    "message_type",
    "sequence",
    "payload_size",
    "packet_size",
    "rssi_dbm",
    "snr_db",
    "signal_quality",
    "hops",
    "rtt_ms",
    "status",
)
SYSTEM_FIELDS = (
    "timestamp",
    "cpu_percent",
    "memory_used_bytes",
    "memory_percent",
    "cpu_temperature_c",
    "process_cpu_percent",
    "process_rss_bytes",
    "disk_free_bytes",
    "uptime_sec",
)


class Storage:
    packets: csv.DictWriter
    system: csv.DictWriter

    def __init__(self, root: str, node_id: str) -> None:
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
        self.path = (
            Path(root).expanduser() / f"session-{stamp}-{node_id}-{uuid4().hex[:8]}"
        )
        self.path.mkdir(parents=True)
        self.files: list[TextIO] = []
        try:
            for name, fields in (("packets", PACKET_FIELDS), ("system", SYSTEM_FIELDS)):
                stream = (self.path / f"{name}.csv").open(
                    "w", newline="", encoding="utf-8"
                )
                self.files.append(stream)
                writer = csv.DictWriter(stream, fieldnames=fields)
                writer.writeheader()
                setattr(self, name, writer)
        except BaseException:
            self.close()
            raise
        self.flush()

    def write_json(self, name: str, data: dict) -> None:
        target = self.path / name
        temporary = target.with_suffix(target.suffix + ".tmp")
        with temporary.open("w", encoding="utf-8") as stream:
            json.dump(data, stream, indent=2, ensure_ascii=False, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, target)

    def flush(self, *, sync: bool = False) -> None:
        for stream in self.files:
            stream.flush()
            if sync:
                # ``flush`` only moves data to the kernel.  Sync the file so
                # that a process termination or host failure cannot discard
                # the newest packet/system rows still held by the OS.
                os.fsync(stream.fileno())

    def close(self) -> None:
        for stream in self.files:
            stream.close()


def configure_logging(storage: Storage, level: str) -> list[logging.Handler]:
    import time

    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(name)s: %(message)s")
    formatter.converter = time.gmtime
    root = logging.getLogger()
    root.setLevel(level)
    handlers = [
        logging.StreamHandler(),
        logging.FileHandler(storage.path / "app.log", encoding="utf-8"),
    ]
    for handler in handlers:
        handler.setFormatter(formatter)
        root.addHandler(handler)
    return handlers
