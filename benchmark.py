"""Application echo engine, independent of RNS and of wall clock differences."""

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from uuid import UUID, uuid4

from config import Config
from metrics import Metrics
from monitor import Monitor
from protocol import HEADER_SIZE, Message, MessageType
from storage import Storage
from transports.base import IncomingMessage, Transport, utc_now

LOG = logging.getLogger(__name__)


@dataclass
class Request:
    message: Message
    sent_ns: int
    peer_id: str | None
    state: str = "pending"


class Benchmark:
    def __init__(
        self,
        config: Config,
        transport: Transport,
        storage: Storage,
        mode: str,
        destination: str | None = None,
        session_id: UUID | None = None,
    ) -> None:
        self.config = config
        self.transport = transport
        self.storage = storage
        self.mode = mode
        self.destination = destination
        self.session_id = session_id or uuid4()
        self.metrics = Metrics()
        self.requests: dict[int, Request] = {}
        self._pending: set[int] = set()
        self.peer: str | None = None
        self.stop = asyncio.Event()
        self._lock = asyncio.Lock()
        self._accept_requests = True
        self._metadata: dict = {}

    @property
    def pending(self) -> int:
        return len(self._pending)

    def _row(
        self,
        message: Message | None,
        direction: str,
        status: str,
        timestamp: str | None = None,
        peer_id: str | None = None,
        incoming: IncomingMessage | None = None,
        rtt_ms: float | None = None,
    ) -> None:
        row = dict(
            timestamp=timestamp or utc_now(),
            session_id=str(message.session_id) if message else None,
            node_id=self.config.application.node_id,
            peer_id=peer_id,
            direction=direction,
            message_type=(
                "REQUEST"
                if message.message_type == MessageType.ECHO_REQUEST
                else "RESPONSE"
            )
            if message
            else None,
            sequence=message.sequence if message else None,
            payload_size=len(message.payload) if message else None,
            packet_size=len(message.encode()) if message else None,
            rtt_ms=rtt_ms,
            status=status,
        )
        if incoming is not None:
            row.update(
                timestamp=incoming.timestamp,
                peer_id=incoming.sender_id,
                packet_size=len(incoming.data),
                rssi_dbm=incoming.rssi_dbm,
                snr_db=incoming.snr_db,
                signal_quality=incoming.signal_quality,
                hops=incoming.hops,
            )
        self.storage.packets.writerow(row)
        LOG.debug(
            "%s %s seq=%s peer=%s", direction, status, row["sequence"], row["peer_id"]
        )

    async def send_request(self, sequence: int, payload: bytes) -> None:
        message = Message(MessageType.ECHO_REQUEST, self.session_id, sequence, payload)
        # A fast response may enter the queue before send() returns. Serialise
        # bookkeeping, retaining the callback's independent receive timestamp.
        async with self._lock:
            try:
                if self.peer is None:
                    raise ConnectionError("No connected peer")
                result = await self.transport.send(message.encode(), self.peer)
            except Exception:
                self.metrics.counters["errors"] += 1
                self._row(message, "TX", "send_error", peer_id=self.destination)
                LOG.exception("Request %d submission failed", sequence)
                return
            self.requests[sequence] = Request(
                message, result.monotonic_ns, result.peer_id
            )
            self._pending.add(sequence)
            self.metrics.counters["requests_sent"] += 1
            self._count_tx(message)
            self._row(message, "TX", "sent", result.timestamp, result.peer_id)

    def _count_tx(self, message: Message) -> None:
        self.metrics.counters["tx_application_bytes"] += len(message.encode())
        self.metrics.counters["tx_payload_bytes"] += len(message.payload)

    async def handle(self, incoming: IncomingMessage) -> None:
        self.metrics.counters["rx_application_bytes"] += len(incoming.data)
        for name in ("rssi_dbm", "snr_db", "signal_quality", "hops"):
            self.metrics.observe(name, getattr(incoming, name))
        try:
            message = Message.decode(incoming.data)
        except ValueError as error:
            self.metrics.counters["errors"] += 1
            self._row(None, "RX", "malformed", incoming=incoming)
            LOG.warning(
                "Ignoring malformed message from %s: %s", incoming.sender_id, error
            )
            return
        self.metrics.counters["rx_payload_bytes"] += len(message.payload)
        if message.message_type == MessageType.ECHO_REQUEST:
            if self.mode != "server" or not self._accept_requests:
                self._row(message, "RX", "ignored_request", incoming=incoming)
                return
            self.metrics.counters["requests_received"] += 1
            self._row(message, "RX", "received", incoming=incoming)
            response = message.response()
            try:
                sent = await self.transport.send(response.encode(), incoming.reply_to)
            except Exception:
                self.metrics.counters["errors"] += 1
                self._row(response, "TX", "send_error", peer_id=incoming.sender_id)
                LOG.exception("Echo response submission failed")
                return
            self.metrics.counters["responses_sent"] += 1
            self._count_tx(response)
            self._row(response, "TX", "sent", sent.timestamp, sent.peer_id)
            return
        # Never answer a RESPONSE, including on the server.
        if self.mode != "client":
            self._row(message, "RX", "ignored_response", incoming=incoming)
            return
        request = self.requests.get(message.sequence)
        if (
            message.session_id != self.session_id
            or request is None
            or incoming.reply_to != self.peer
            or request.state == "incomplete"
        ):
            self._row(message, "RX", "unmatched", incoming=incoming)
            return
        if (
            message.payload != request.message.payload
            or incoming.monotonic_ns < request.sent_ns
        ):
            self.metrics.counters["errors"] += 1
            self._row(message, "RX", "invalid_response", incoming=incoming)
            return
        if request.state in {"received", "late"}:
            self.metrics.counters["duplicates"] += 1
            self._row(message, "RX", "duplicate", incoming=incoming)
            return
        rtt = (incoming.monotonic_ns - request.sent_ns) / 1e6
        self._pending.discard(message.sequence)
        self.metrics.counters["unique_responses"] += 1
        if incoming.monotonic_ns > self._deadline(request):
            if request.state != "timeout":
                self._timeout(request)
            request.state = "late"
            self.metrics.counters["late_responses"] += 1
            self.metrics.observe("late_rtt_ms", rtt)
            status = "late"
        else:
            # Arrival time is authoritative, even if processing was delayed
            # until after the deadline by a busy event loop.
            if request.state == "timeout":
                self.metrics.counters["timeouts"] -= 1
                self._row(
                    request.message,
                    "EVENT",
                    "timeout_retracted",
                    peer_id=request.peer_id,
                )
            request.state = "received"
            self.metrics.counters["successful_responses"] += 1
            self.metrics.observe("rtt_ms", rtt)
            status = "received"
        self._row(message, "RX", status, incoming=incoming, rtt_ms=rtt)

    def _deadline(self, request: Request) -> int:
        return request.sent_ns + int(self.config.benchmark.timeout_sec * 1e9)

    def _timeout(self, request: Request) -> None:
        request.state = "timeout"
        self._pending.discard(request.message.sequence)
        self.metrics.counters["timeouts"] += 1
        self._row(request.message, "EVENT", "timeout", peer_id=request.peer_id)
        LOG.info("Echo timeout: sequence=%d", request.message.sequence)

    def expire(self, now_ns: int | None = None) -> None:
        now = time.monotonic_ns() if now_ns is None else now_ns
        for sequence in list(self._pending):
            request = self.requests[sequence]
            if request.state == "pending" and now > self._deadline(request):
                self._timeout(request)

    async def _receive_loop(self) -> None:
        while True:
            try:
                incoming = await asyncio.wait_for(self.transport.receive(), 0.05)
            except TimeoutError:
                incoming = None
            async with self._lock:
                if incoming is not None:
                    await self.handle(incoming)
                self.expire()

    def save(self) -> None:
        self.storage.write_json(
            "summary.json",
            self.metrics.summary(
                str(self.session_id), self.config.application.node_id, self.pending
            ),
        )
        self.storage.flush(sync=True)

    async def _periodic(self) -> None:
        next_save = asyncio.get_running_loop().time()
        while True:
            if asyncio.get_running_loop().time() >= next_save:
                self.save()
                next_save = (
                    asyncio.get_running_loop().time()
                    + self.config.statistics.save_interval_sec
                )
            # Keep CSV data durable between summary snapshots as well.  The
            # final save handles SIGINT/SIGTERM, while this bounds data loss
            # for an abrupt process or host termination to one flush period.
            self.storage.flush(sync=True)
            await asyncio.sleep(self.config.statistics.flush_interval_sec)

    async def _monitor(self) -> None:
        monitor = Monitor(self.storage.path)
        while True:
            sample = await asyncio.to_thread(monitor.sample)
            self.storage.system.writerow(sample)
            for name, value in sample.items():
                if name != "timestamp":
                    self.metrics.observe(f"system.{name}", value)
            await asyncio.sleep(self.config.monitoring.interval_sec)

    async def _wait_interval(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.stop.wait(), seconds)
        except TimeoutError:
            pass

    async def _work(self) -> None:
        if self.mode == "server":
            await self.stop.wait()
            self._accept_requests = False
            # Finish an echo already being submitted before stopping RX.
            try:
                async with asyncio.timeout(self.config.benchmark.shutdown_grace_sec):
                    async with self._lock:
                        pass
            except TimeoutError:
                LOG.warning("Server response drain deadline reached")
            return
        sequence = 0
        payload = os.urandom(self.config.benchmark.payload_size)
        while not self.stop.is_set() and (
            self.config.benchmark.count == 0 or sequence < self.config.benchmark.count
        ):
            await self.send_request(sequence, payload)
            sequence += 1
            if (
                self.config.benchmark.count == 0
                or sequence < self.config.benchmark.count
            ):
                await self._wait_interval(self.config.benchmark.interval_sec)
        LOG.info("Generation stopped; draining outstanding requests")
        deadline = (
            asyncio.get_running_loop().time() + self.config.benchmark.shutdown_grace_sec
        )
        while self.pending and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.02)

    async def run(self) -> None:
        tasks: list[asyncio.Task] = []
        connection: asyncio.Task | None = None
        stop_waiter: asyncio.Task | None = None
        self._metadata = {
            "session_id": str(self.session_id),
            "mode": self.mode,
            "destination": self.destination,
            "config": self.config.to_dict(),
            "protocol_version": 1,
            "header_size": HEADER_SIZE,
            "started_at": self.metrics.started_at,
        }
        try:
            self.storage.write_json("metadata.json", self._metadata)
            self.save()
            if self.mode == "client" and (
                HEADER_SIZE + self.config.benchmark.payload_size
                > self.transport.max_packet_size
            ):
                raise ValueError(
                    f"payload_size exceeds limit: "
                    f"{self.transport.max_packet_size - HEADER_SIZE} bytes"
                )
            connection = asyncio.create_task(self.transport.connect(self.destination))
            stop_waiter = asyncio.create_task(self.stop.wait())
            done, _ = await asyncio.wait(
                (connection, stop_waiter), return_when=asyncio.FIRST_COMPLETED
            )
            if connection not in done:
                return
            self.peer = await connection
            if self.mode == "client" and self.peer is None:
                raise ConnectionError("Transport returned no client route")
            self._metadata.update(
                local_destination=self.transport.local_id,
                max_packet_size=self.transport.max_packet_size,
            )
            self.storage.write_json("metadata.json", self._metadata)
            LOG.info(
                "%s ready: destination=%s results=%s",
                self.mode,
                self.transport.local_id,
                self.storage.path,
            )
            if self.mode == "server":
                print(f"Server destination: {self.transport.local_id}", flush=True)
            tasks = [
                asyncio.create_task(self._receive_loop()),
                asyncio.create_task(self._periodic()),
            ]
            if self.config.monitoring.enabled:
                tasks.append(asyncio.create_task(self._monitor()))
            work = asyncio.create_task(self._work())
            tasks.append(work)
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                # Propagate failures instead of silently losing a worker.
                task.result()
        except asyncio.CancelledError:
            LOG.info("Benchmark task cancelled")
            raise
        except Exception:
            self.metrics.counters["errors"] += 1
            LOG.exception("Benchmark failed")
            raise
        finally:
            self._accept_requests = False
            for task in [*tasks, connection, stop_waiter]:
                if task is not None:
                    task.cancel()
            await asyncio.gather(
                *(
                    task
                    for task in [*tasks, connection, stop_waiter]
                    if task is not None
                ),
                return_exceptions=True,
            )
            self.expire()
            for request in self.requests.values():
                if request.state == "pending":
                    request.state = "incomplete"
                    self.metrics.counters["incomplete"] += 1
                    self._row(
                        request.message, "EVENT", "incomplete", peer_id=request.peer_id
                    )
            self._pending.clear()
            try:
                await self.transport.disconnect()
            except Exception:
                self.metrics.counters["errors"] += 1
                LOG.exception("Transport cleanup failed")
                raise
            finally:
                self.metrics.ended_ns = time.monotonic_ns()
                try:
                    self.save()
                finally:
                    self.storage.close()
