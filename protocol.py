"""Version 1 application framing; integers use network byte order."""

import struct
from dataclasses import dataclass
from enum import IntEnum
from uuid import UUID

VERSION = 1
HEADER = struct.Struct("!BB16sQ")
HEADER_SIZE = HEADER.size


class MessageType(IntEnum):
    ECHO_REQUEST = 1
    ECHO_RESPONSE = 2


@dataclass(frozen=True, slots=True)
class Message:
    message_type: MessageType
    session_id: UUID
    sequence: int
    payload: bytes

    def encode(self) -> bytes:
        if not isinstance(self.message_type, MessageType):
            raise ValueError("Unknown message type")
        if not 0 <= self.sequence < 2**64:
            raise ValueError("Sequence must be uint64")
        return (
            HEADER.pack(
                VERSION, self.message_type, self.session_id.bytes, self.sequence
            )
            + self.payload
        )

    @classmethod
    def decode(cls, data: bytes) -> "Message":
        if len(data) < HEADER_SIZE:
            raise ValueError("Truncated message header")
        version, kind, session, sequence = HEADER.unpack_from(data)
        if version != VERSION:
            raise ValueError(f"Unsupported protocol version: {version}")
        return cls(MessageType(kind), UUID(bytes=session), sequence, data[HEADER_SIZE:])

    def response(self) -> "Message":
        return Message(
            MessageType.ECHO_RESPONSE, self.session_id, self.sequence, self.payload
        )
