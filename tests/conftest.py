import asyncio
import time

import pytest

from benchmark import Benchmark
from config import load_config
from protocol import Message
from storage import Storage
from transports.base import IncomingMessage, SendResult, Transport, utc_now


class MockTransport(Transport):
    local_id = "mock-local"
    max_packet_size = 431

    def __init__(self, echo=False, fail=False):
        self.queue = asyncio.Queue()
        self.sent = []
        self.echo = echo
        self.fail = fail
        self.disconnected = False

    async def connect(self, destination=None):
        return "route" if destination else None

    async def disconnect(self):
        self.disconnected = True

    async def send(self, data, peer):
        if self.fail:
            raise ConnectionError("mock failure")
        now = time.monotonic_ns()
        self.sent.append((peer, data))
        if self.echo:
            response = Message.decode(data).response().encode()
            # An echo is intentionally queued before send returns.
            self.queue.put_nowait(
                IncomingMessage(
                    response,
                    "remote",
                    peer,
                    utc_now(),
                    now + 1_000_000,
                    rssi_dbm=-90,
                    snr_db=4.5,
                    hops=2,
                )
            )
        return SendResult(utc_now(), now, "remote")

    async def receive(self):
        return await self.queue.get()


@pytest.fixture
def engine(tmp_path):
    config = load_config()
    config.benchmark.timeout_sec = 0.05
    config.benchmark.interval_sec = 0.01
    config.benchmark.shutdown_grace_sec = 0.1
    config.benchmark.count = 3
    config.monitoring.enabled = False
    transport = MockTransport()
    storage = Storage(str(tmp_path), "test")
    benchmark = Benchmark(config, transport, storage, "client", "destination")
    benchmark.peer = "route"
    yield benchmark, transport, storage
    storage.close()
