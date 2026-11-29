"""Console entrypoint. One RNS runtime per process; run under Python 3.11+."""

import asyncio
import logging
import platform
import signal
import time
from importlib.metadata import version
from uuid import uuid4

from benchmark import Benchmark
from config import parse_args
from metrics import Metrics
from storage import Storage, configure_logging
from transports.reticulum import ReticulumTransport, initialize_runtime


async def run_application(benchmark: Benchmark) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, benchmark.stop.set)
    try:
        await benchmark.run()
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv: list[str] | None = None) -> int:
    args, config = parse_args(argv)
    storage = Storage(config.application.results_dir, config.application.node_id)
    handlers = configure_logging(storage, config.application.log_level)
    session_id = uuid4()
    initial_metrics = Metrics()
    benchmark: Benchmark | None = None
    try:
        storage.write_json(
            "metadata.json",
            {
                "session_id": str(session_id),
                "mode": args.mode,
                "destination": args.destination,
                "config": config.to_dict(),
                "state": "initializing",
            },
        )
        storage.write_json(
            "summary.json",
            initial_metrics.summary(str(session_id), config.application.node_id),
        )
        # RNS's constructor installs signal handlers, so it must run on the
        # main thread, before our asyncio handlers. All subsequent waiting,
        # packet submission and radio operations run asynchronously/in workers.
        runtime = initialize_runtime(config.reticulum)
        transport = ReticulumTransport(config.reticulum, runtime)
        benchmark = Benchmark(
            config, transport, storage, args.mode, args.destination, session_id
        )
        benchmark.metrics = initial_metrics
        logging.info(
            "Python=%s RNS=%s psutil=%s",
            platform.python_version(),
            version("rns"),
            version("psutil"),
        )
        asyncio.run(run_application(benchmark))
        return 0
    except KeyboardInterrupt:
        return 130
    except Exception:
        logging.exception("Application failed")
        if benchmark is None:
            initial_metrics.counters["errors"] += 1
            initial_metrics.ended_ns = time.monotonic_ns()
            storage.write_json(
                "summary.json",
                initial_metrics.summary(str(session_id), config.application.node_id),
            )
        return 1
    finally:
        storage.close()
        for handler in handlers:
            logging.getLogger().removeHandler(handler)
            handler.close()


if __name__ == "__main__":
    raise SystemExit(main())
