import asyncio
import json
import time
from dataclasses import replace
from uuid import uuid4

from protocol import Message, MessageType
from transports.base import IncomingMessage, utc_now


def response(engine, sequence=0, elapsed_ns=10_000_000):
    request = engine.requests[sequence]
    return IncomingMessage(
        request.message.response().encode(),
        "remote",
        "route",
        utc_now(),
        request.sent_ns + elapsed_ns,
    )


def test_matching_rtt_and_duplicate(engine):
    app, _, _ = engine

    async def scenario():
        await app.send_request(0, b"test")
        incoming = response(app)
        await app.handle(incoming)
        await app.handle(incoming)
        assert app.metrics.counters["unique_responses"] == 1
        assert app.metrics.counters["successful_responses"] == 1
        assert app.metrics.counters["duplicates"] == 1
        assert app.metrics.samples["rtt_ms"] == [10.0]
        assert app.pending == 0

    asyncio.run(scenario())


def test_timeout_late_and_late_duplicate(engine):
    app, _, _ = engine

    async def scenario():
        await app.send_request(0, b"test")
        app.expire(app.requests[0].sent_ns + 100_000_000)
        app.expire(app.requests[0].sent_ns + 200_000_000)
        await app.handle(response(app, elapsed_ns=100_000_000))
        await app.handle(response(app, elapsed_ns=110_000_000))
        assert app.metrics.counters["timeouts"] == 1
        assert app.metrics.counters["late_responses"] == 1
        assert app.metrics.counters["duplicates"] == 1
        assert app.metrics.counters["unique_responses"] == 1
        assert app.metrics.counters["successful_responses"] == 0
        assert app.metrics.samples["rtt_ms"] == []
        assert app.metrics.samples["late_rtt_ms"] == [100]

    asyncio.run(scenario())


def test_delayed_processing_uses_receive_timestamp(engine):
    app, _, _ = engine

    async def scenario():
        await app.send_request(0, b"test")
        incoming = response(app)
        app.expire(app.requests[0].sent_ns + 200_000_000)
        await app.handle(incoming)
        assert app.metrics.counters["timeouts"] == 0
        assert app.metrics.counters["successful_responses"] == 1

    asyncio.run(scenario())


def test_foreign_session_route_sequence_and_corrupt_echo(engine):
    app, _, _ = engine

    async def scenario():
        await app.send_request(0, b"test")
        valid = response(app)
        for data, route in (
            (Message(MessageType.ECHO_RESPONSE, uuid4(), 0, b"test").encode(), "route"),
            (
                Message(
                    MessageType.ECHO_RESPONSE, app.session_id, 99, b"test"
                ).encode(),
                "route",
            ),
            (valid.data, "other-link"),
            (
                Message(MessageType.ECHO_RESPONSE, app.session_id, 0, b"bad").encode(),
                "route",
            ),
        ):
            await app.handle(replace(valid, data=data, reply_to=route))
        assert app.pending == 1
        assert app.metrics.counters["unique_responses"] == 0
        assert app.metrics.counters["errors"] == 1

    asyncio.run(scenario())


def test_server_echoes_on_original_route_never_responses(engine):
    app, transport, _ = engine
    app.mode = "server"

    async def scenario():
        message = Message(MessageType.ECHO_REQUEST, uuid4(), 4, b"hello")
        incoming = IncomingMessage(
            message.encode(), None, "client-2", utc_now(), time.monotonic_ns()
        )
        await app.handle(incoming)
        assert transport.sent == [("client-2", message.response().encode())]
        await app.handle(replace(incoming, data=message.response().encode()))
        await app.handle(replace(incoming, data=b"malformed"))
        assert len(transport.sent) == 1
        assert app.metrics.counters["requests_received"] == 1
        assert app.metrics.counters["responses_sent"] == 1
        assert app.metrics.counters["errors"] == 1

    asyncio.run(scenario())


def test_send_errors_are_not_timeouts(engine):
    app, transport, _ = engine
    transport.fail = True

    async def scenario():
        await app.send_request(0, b"test")
        app.expire()
        assert app.metrics.counters["errors"] == 1
        assert app.metrics.counters["requests_sent"] == 0
        assert app.metrics.counters["timeouts"] == 0
        assert app.metrics.counters["tx_application_bytes"] == 0

    asyncio.run(scenario())


def test_finite_run_and_saved_results(engine):
    app, transport, storage = engine
    transport.echo = True
    asyncio.run(app.run())
    summary = json.loads((storage.path / "summary.json").read_text())
    assert summary["requests_sent"] == summary["unique_responses"] == 3
    assert summary["echo_success_ratio"] == 1
    assert summary["tx_application_bytes"] == 3 * (26 + 32)
    assert summary["rx_payload_bytes"] == 3 * 32
    assert summary["incomplete"] == summary["pending"] == summary["timeouts"] == 0
    assert transport.disconnected
    assert (storage.path / "metadata.json").exists()
    assert len((storage.path / "packets.csv").read_text().splitlines()) == 7


def test_missing_echoes_time_out(engine):
    app, _, storage = engine
    asyncio.run(app.run())
    summary = json.loads((storage.path / "summary.json").read_text())
    assert summary["timeouts"] == 3
    assert summary["incomplete"] == 0


def test_stop_continuous_marks_incomplete(engine):
    app, transport, storage = engine
    app.config.benchmark.count = 0
    app.config.benchmark.timeout_sec = 100
    app.config.benchmark.shutdown_grace_sec = 0.01

    async def scenario():
        task = asyncio.create_task(app.run())
        while not transport.sent:
            await asyncio.sleep(0.001)
        app.stop.set()
        await asyncio.wait_for(task, 1)

    asyncio.run(scenario())
    summary = json.loads((storage.path / "summary.json").read_text())
    assert summary["requests_sent"] >= 1
    assert summary["timeouts"] == 0
    assert summary["incomplete"] == summary["requests_sent"]
    assert transport.disconnected


def test_stop_during_discovery(engine):
    app, transport, storage = engine

    async def wait_forever(destination):
        await asyncio.Event().wait()

    transport.connect = wait_forever

    async def scenario():
        task = asyncio.create_task(app.run())
        await asyncio.sleep(0.01)
        app.stop.set()
        await asyncio.wait_for(task, 1)

    asyncio.run(scenario())
    assert transport.disconnected
    assert json.loads((storage.path / "summary.json").read_text())["pending"] == 0


def test_oversize_payload_fails_before_connect_and_saves_error(engine):
    import pytest

    app, transport, storage = engine
    app.config.benchmark.payload_size = 406
    with pytest.raises(ValueError, match="405"):
        asyncio.run(app.run())
    assert transport.disconnected
    summary = json.loads((storage.path / "summary.json").read_text())
    assert summary["errors"] == 1
    assert summary["requests_sent"] == 0


def test_no_route_saves_error_and_closes_transport(engine):
    import pytest

    app, transport, storage = engine

    async def fail(destination):
        raise TimeoutError("No route")

    transport.connect = fail
    with pytest.raises(TimeoutError, match="No route"):
        asyncio.run(app.run())
    assert transport.disconnected
    assert json.loads((storage.path / "summary.json").read_text())["errors"] == 1
