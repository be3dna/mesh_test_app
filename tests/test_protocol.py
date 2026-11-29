import struct
from uuid import uuid4

import pytest

from protocol import HEADER_SIZE, Message, MessageType


@pytest.mark.parametrize("kind", list(MessageType))
@pytest.mark.parametrize("payload", [b"", b"\x00\xff" * 20])
def test_roundtrip(kind, payload):
    message = Message(kind, uuid4(), 2**64 - 1, payload)
    assert len(message.encode()) == HEADER_SIZE + len(payload)
    assert Message.decode(message.encode()) == message
    response = message.response()
    assert response.message_type == MessageType.ECHO_RESPONSE
    assert (response.session_id, response.sequence, response.payload) == (
        message.session_id,
        message.sequence,
        payload,
    )


@pytest.mark.parametrize("size", range(26))
def test_truncation(size):
    with pytest.raises(ValueError):
        Message.decode(bytes(size))


@pytest.mark.parametrize("version,kind", [(0, 1), (2, 1), (1, 0), (1, 3)])
def test_invalid_fields(version, kind):
    with pytest.raises(ValueError):
        Message.decode(struct.pack("!BB16sQ", version, kind, bytes(16), 0))


@pytest.mark.parametrize("sequence", [-1, 2**64])
def test_sequence_limits(sequence):
    with pytest.raises(ValueError):
        Message(MessageType.ECHO_REQUEST, uuid4(), sequence, b"").encode()
