import asyncio
import threading
from types import SimpleNamespace
from uuid import uuid4

import pytest

from config import Reticulum
from transports.reticulum import ReticulumTransport

RNS = pytest.importorskip("RNS")


def test_identity_is_persistent_and_locked(tmp_path):
    options = Reticulum(identity_path=str(tmp_path / "identity"))
    transport = ReticulumTransport(options, SimpleNamespace())
    first = transport._load_identity()
    assert (tmp_path / "identity").stat().st_mode & 0o777 == 0o600
    other = ReticulumTransport(options, SimpleNamespace())
    try:
        with pytest.raises(RuntimeError, match="in use"):
            other._load_identity()
    finally:
        if other._identity_lock:
            other._identity_lock.close()
        transport._identity_lock.close()
    transport._identity_lock = None
    second = transport._load_identity()
    assert first.hash == second.hash
    transport._identity_lock.close()


def test_corrupt_identity_is_never_replaced(tmp_path):
    path = tmp_path / "identity"
    path.write_bytes(b"broken")
    transport = ReticulumTransport(
        Reticulum(identity_path=str(path)), SimpleNamespace()
    )
    try:
        with pytest.raises(ValueError, match="refusing to replace"):
            transport._load_identity()
        assert path.read_bytes() == b"broken"
    finally:
        transport._identity_lock.close()


def test_callback_thread_copies_packet_metrics_and_routes():
    async def scenario():
        runtime = SimpleNamespace(
            is_connected_to_shared_instance=True,
            get_packet_rssi=lambda _: -101,
            get_packet_snr=lambda _: 2.5,
            get_packet_q=lambda _: None,
        )
        adapter = ReticulumTransport(Reticulum(), runtime)
        adapter._loop = asyncio.get_running_loop()
        link = SimpleNamespace(
            initiator=True,
            destination=SimpleNamespace(hash=b"server"),
            link_id=uuid4().bytes,
        )
        packet = SimpleNamespace(
            rssi=None, snr=None, q=None, hops=3, packet_hash=b"hash"
        )
        thread = threading.Thread(
            target=adapter._received, args=(link, b"data", packet)
        )
        thread.start()
        incoming = await asyncio.wait_for(adapter.receive(), 1)
        thread.join()
        assert incoming.data == b"data"
        assert incoming.sender_id == b"server".hex()
        assert incoming.reply_to == link.link_id.hex()
        assert incoming.rssi_dbm == -101
        assert incoming.snr_db == 2.5
        assert incoming.signal_quality is None
        assert incoming.hops == 3
        assert incoming.monotonic_ns > 0
        await adapter.disconnect()

    asyncio.run(scenario())


def test_send_false_is_error_but_none_is_success(monkeypatch):
    async def scenario():
        adapter = ReticulumTransport(Reticulum(), SimpleNamespace())
        link = SimpleNamespace(
            status=RNS.Link.ACTIVE,
            initiator=True,
            destination=SimpleNamespace(hash=b"server"),
        )
        adapter._links["route"] = link
        monkeypatch.setattr(
            RNS, "Packet", lambda *a, **kw: SimpleNamespace(send=lambda: False)
        )
        with pytest.raises(ConnectionError):
            await adapter.send(b"hello", "route")
        monkeypatch.setattr(
            RNS, "Packet", lambda *a, **kw: SimpleNamespace(send=lambda: None)
        )
        assert (await adapter.send(b"hello", "route")).peer_id == b"server".hex()
        with pytest.raises(ValueError, match="MDU"):
            await adapter.send(bytes(432), "route")
        with pytest.raises(ConnectionError):
            await adapter.send(b"hello", "missing")

    asyncio.run(scenario())
