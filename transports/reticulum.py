"""RNS Link adapter. RNS construction must run on the process main thread."""

import asyncio
import fcntl
import logging
import os
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from config import Reticulum as Options
from transports.base import IncomingMessage, SendResult, Transport, utc_now

LOG = logging.getLogger(__name__)


def initialize_runtime(options: Options) -> Any:
    """Call before asyncio.run: RNS installs signal handlers in its constructor."""
    import RNS

    config_dir = Path(options.config_dir).expanduser()
    if not (config_dir / "config").is_file():
        raise ValueError(f"Configure Reticulum first: missing {config_dir / 'config'}")
    return RNS.Reticulum(configdir=str(config_dir))


class ReticulumTransport(Transport):
    def __init__(self, options: Options, runtime: Any) -> None:
        import RNS

        self.rns = RNS
        self.options = options
        self.runtime = runtime
        self.max_packet_size = RNS.Link.MDU  # Conservative even with MTU discovery.
        self.local_id = ""
        self.identity: Any = None
        self.destination: Any = None
        self._identity_lock: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._queue: asyncio.Queue[IncomingMessage] = asyncio.Queue()
        self._links: dict[str, Any] = {}
        self._pending_links: set[Any] = set()
        self._ready: set[str] = set()
        self._announce_task: asyncio.Task | None = None
        self._closed = False

    def _load_identity(self) -> Any:
        path = Path(self.options.identity_path).expanduser().absolute()
        path.parent.mkdir(parents=True, exist_ok=True)
        self._identity_lock = path.with_suffix(path.suffix + ".lock").open("a")
        try:
            fcntl.flock(self._identity_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError(
                "Identity is in use; use a separate identity per process"
            ) from error
        if path.exists():
            identity = self.rns.Identity.from_file(str(path))
            if identity is None:
                raise ValueError(f"Cannot load identity {path}; refusing to replace it")
            return identity
        identity = self.rns.Identity()
        descriptor, temporary = tempfile.mkstemp(dir=path.parent, prefix=".identity-")
        os.close(descriptor)
        try:
            if not identity.to_file(temporary):
                raise OSError("Could not save RNS identity")
            os.replace(temporary, path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)
        return identity

    def _post(self, callback: Callable, *args: Any) -> None:
        if self._loop is not None:
            try:
                self._loop.call_soon_threadsafe(callback, *args)
            except RuntimeError:
                LOG.debug("Discarding RNS callback after loop shutdown")

    def _peer_id(self, link: Any) -> str | None:
        if link.initiator:
            return link.destination.hash.hex()
        identity = link.get_remote_identity()
        if identity is None:
            return None
        return self.rns.Destination.hash_from_name_and_identity(
            f"{self.options.app_name}.echo", identity
        ).hex()

    def _received(self, link: Any, data: bytes, packet: Any) -> None:
        received_ns, timestamp = time.monotonic_ns(), utc_now()
        try:
            # Copy this packet's values, never a stale last-value Link metric.
            values = {}
            for field, attribute, getter in (
                ("rssi_dbm", "rssi", "get_packet_rssi"),
                ("snr_db", "snr", "get_packet_snr"),
                ("signal_quality", "q", "get_packet_q"),
            ):
                value = getattr(packet, attribute, None)
                if value is None and self.runtime.is_connected_to_shared_instance:
                    value = getattr(self.runtime, getter)(packet.packet_hash)
                values[field] = value
            incoming = IncomingMessage(
                bytes(data),
                self._peer_id(link),
                link.link_id.hex(),
                timestamp,
                received_ns,
                hops=getattr(packet, "hops", None),
                **values,
            )
            self._post(self._enqueue, incoming)
        except Exception:
            LOG.exception("Failed to capture incoming RNS packet")

    def _enqueue(self, incoming: IncomingMessage) -> None:
        if not self._closed:
            self._queue.put_nowait(incoming)

    def _remember(self, link: Any) -> None:
        self._pending_links.discard(link)
        if self._closed:
            # A late establishment callback must not resurrect an owned link.
            self._loop.create_task(asyncio.to_thread(link.teardown))
            return
        self._links[link.link_id.hex()] = link
        self._ready.add(link.link_id.hex())
        LOG.info(
            "Link established: route=%s peer=%s",
            link.link_id.hex(),
            self._peer_id(link),
        )

    def _link_closed(self, link: Any) -> None:
        self._links.pop(link.link_id.hex(), None)
        self._ready.discard(link.link_id.hex())
        LOG.info("Link closed: %s", link.link_id.hex())

    def _established(self, link: Any) -> None:
        if self._closed:
            link.teardown()
            return
        link.track_phy_stats(True)
        link.set_packet_callback(
            lambda data, packet: self._received(link, data, packet)
        )
        link.set_link_closed_callback(
            lambda closed: self._post(self._link_closed, closed)
        )
        if link.initiator:
            link.identify(self.identity)
        self._post(self._remember, link)

    async def connect(self, destination: str | None = None) -> str | None:
        self._loop = asyncio.get_running_loop()
        self.identity = await self._worker(self._load_identity)
        self.local_id = self.rns.Destination.hash_from_name_and_identity(
            f"{self.options.app_name}.echo", self.identity
        ).hex()
        if destination is None:
            self.destination = self.rns.Destination(
                self.identity,
                self.rns.Destination.IN,
                self.rns.Destination.SINGLE,
                self.options.app_name,
                "echo",
            )
            self.destination.set_link_established_callback(self._established)
            self._announce_task = asyncio.create_task(self._announce_loop())
            return None
        target = bytes.fromhex(destination)
        if len(target) != self.rns.Identity.TRUNCATED_HASHLENGTH // 8:
            raise ValueError("Invalid RNS destination hash length")
        deadline = asyncio.get_running_loop().time() + self.options.connect_timeout_sec
        if not self.rns.Transport.has_path(target):
            LOG.info("Requesting path to %s", destination)
            await asyncio.to_thread(self.rns.Transport.request_path, target)
        while not self.rns.Transport.has_path(target):
            if self._loop.time() >= deadline:
                raise TimeoutError(f"No route to {destination}")
            await asyncio.sleep(0.1)
        remote = self.rns.Identity.recall(target)
        if remote is None:
            raise ConnectionError("Path exists, but destination identity is unknown")
        outgoing = self.rns.Destination(
            remote,
            self.rns.Destination.OUT,
            self.rns.Destination.SINGLE,
            self.options.app_name,
            "echo",
        )
        if outgoing.hash != target:
            raise ValueError("Destination does not match configured app_name.echo")

        def create_link() -> Any:
            created = self.rns.Link(outgoing, established_callback=self._established)
            self._post(self._track_pending, created)
            return created

        link = await self._worker(create_link)
        # A pending link can have link_id=None (RNS creates it asynchronously).
        while (
            link.status != self.rns.Link.ACTIVE
            or link.link_id is None
            or link.link_id.hex() not in self._ready
        ):
            if link.status == self.rns.Link.CLOSED or self._loop.time() >= deadline:
                raise TimeoutError("RNS link establishment failed or timed out")
            await asyncio.sleep(0.05)
        return link.link_id.hex()

    def _track_pending(self, link: Any) -> None:
        if self._closed:
            self._loop.create_task(asyncio.to_thread(link.teardown))
        elif link.link_id is None or link.link_id.hex() not in self._ready:
            self._pending_links.add(link)

    @staticmethod
    async def _worker(operation: Callable, *args: Any) -> Any:
        # Cancelling to_thread alone leaves the underlying thread running.
        # Join it before cleanup can close its identity file/link resources.
        task = asyncio.create_task(asyncio.to_thread(operation, *args))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise

    async def _announce_loop(self) -> None:
        while True:
            try:
                await asyncio.to_thread(self.destination.announce)
                LOG.info("Announce requested for %s", self.local_id)
            except Exception:
                LOG.exception("Announce failed")
            await asyncio.sleep(self.options.announce_interval_sec)

    async def send(self, data: bytes, peer: str) -> SendResult:
        if len(data) > self.max_packet_size:
            raise ValueError(f"Frame exceeds RNS Link MDU ({self.max_packet_size})")
        link = self._links.get(peer)
        if link is None or link.status != self.rns.Link.ACTIVE:
            raise ConnectionError("RNS link unavailable")

        def submit() -> SendResult:
            stamp, now = utc_now(), time.monotonic_ns()
            result = self.rns.Packet(link, data, create_receipt=False).send()
            if result is False:
                raise ConnectionError("RNS rejected packet submission")
            return SendResult(stamp, now, self._peer_id(link))

        return await self._worker(submit)

    async def receive(self) -> IncomingMessage:
        return await self._queue.get()

    async def disconnect(self) -> None:
        self._closed = True
        if self._announce_task is not None:
            self._announce_task.cancel()
            await asyncio.gather(self._announce_task, return_exceptions=True)
        if self.destination is not None:
            self.destination.accepts_links(False)
            self.rns.Transport.deregister_destination(self.destination)
        links = list(set(self._links.values()) | self._pending_links)
        self._links.clear()
        self._pending_links.clear()
        self._ready.clear()
        for link in links:
            try:
                await asyncio.to_thread(link.teardown)
            except Exception:
                LOG.exception("Link teardown failed")
        if self._identity_lock is not None:
            self._identity_lock.close()
            self._identity_lock = None
        # RNS process cleanup runs via its own atexit handler. Never call a
        # global halt or detach an external/shared instance's interfaces here.
