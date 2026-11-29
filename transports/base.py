"""Routes are opaque transport handles, payloads are application frames."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import UTC, datetime


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="microseconds")


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    data: bytes
    sender_id: str | None
    reply_to: str
    timestamp: str
    monotonic_ns: int
    rssi_dbm: float | None = None
    snr_db: float | None = None
    signal_quality: float | None = None
    hops: int | None = None


@dataclass(frozen=True, slots=True)
class SendResult:
    timestamp: str
    monotonic_ns: int
    peer_id: str | None


class Transport(ABC):
    local_id: str = ""
    max_packet_size: int = 0

    @abstractmethod
    async def connect(self, destination: str | None = None) -> str | None:
        """Start receiving; optionally connect and return an opaque peer route."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Release only resources owned by this adapter."""

    @abstractmethod
    async def send(self, data: bytes, peer: str) -> SendResult:
        """Submit a frame; return local submit time, not delivery confirmation."""

    @abstractmethod
    async def receive(self) -> IncomingMessage:
        """Receive a frame with metrics captured at the transport callback."""
