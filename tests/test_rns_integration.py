"""Opt-in TCP loopback test of actual RNS; no radio measurements are implied."""

import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("MESH_RUN_RNS_INTEGRATION") != "1",
        reason="opt-in real RNS TCP loopback test",
    ),
]
ROOT = Path(__file__).resolve().parents[1]
# Only isolated test configurations use low costs. Production RNS settings
# are never modified by the application.
STAMPS = (
    "[stamps]\n  destination_cost = 1\n  destination_value = 1\n"
    "  pr_cost = 1\n  pr_value = 1\n  lr_cost = 0\n  max_workers = 1\n"
)


def test_actual_rns_tcp_echo_and_shutdown(tmp_path):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server_config, client_config = tmp_path / "server-rns", tmp_path / "client-rns"
    for directory in (server_config, client_config):
        directory.mkdir()
    common = (
        "[reticulum]\n  share_instance = No\n  enable_transport = Yes\n"
        "[logging]\n  loglevel = 6\n" + STAMPS + "[interfaces]\n"
    )
    (server_config / "config").write_text(
        common
        + (
            f"  [[Test TCP]]\n    type = TCPServerInterface\n    enabled = Yes\n"
            f"    listen_ip = 127.0.0.1\n    listen_port = {port}\n"
            "    ingress_control = No\n"
        )
    )
    (client_config / "config").write_text(
        common
        + (
            f"  [[Test TCP]]\n    type = TCPClientInterface\n    enabled = Yes\n"
            f"    target_host = 127.0.0.1\n    target_port = {port}\n"
            "    ingress_control = No\n"
        )
    )
    results = tmp_path / "results"
    server_output = (tmp_path / "server.out").open("w+")
    base = [
        sys.executable,
        str(ROOT / "main.py"),
        "server",
        "--node-id",
        "server",
        "--rns-config-dir",
        str(server_config),
        "--identity-path",
        str(tmp_path / "server.identity"),
        "--results-dir",
        str(results),
        "--announce-interval",
        "1",
        "--monitor-interval",
        "0.1",
    ]
    server = subprocess.Popen(
        base, stdout=server_output, stderr=subprocess.STDOUT, cwd=ROOT
    )
    client = None
    try:
        deadline = time.monotonic() + 20
        destination = None
        while time.monotonic() < deadline:
            server_output.seek(0)
            output = server_output.read()
            for line in output.splitlines():
                if line.startswith("Server destination:"):
                    destination = line.split()[-1]
            if destination:
                break
            assert server.poll() is None, output
            time.sleep(0.05)
        assert destination, output
        client_command = [
            sys.executable,
            str(ROOT / "main.py"),
            "client",
            "--destination",
            destination,
            "--node-id",
            "client",
            "--rns-config-dir",
            str(client_config),
            "--identity-path",
            str(tmp_path / "client.identity"),
            "--results-dir",
            str(results),
            "--count",
            "5",
            "--interval",
            "0.1",
            "--timeout",
            "5",
            "--shutdown-grace",
            "5",
            "--connect-timeout",
            "15",
            "--monitor-interval",
            "0.1",
        ]
        completed = subprocess.run(
            client_command, cwd=ROOT, capture_output=True, text=True, timeout=30
        )
        assert completed.returncode == 0, completed.stdout + completed.stderr
        summaries = list(results.glob("*client*/summary.json"))
        summary = json.loads(summaries[0].read_text())
        assert summary["unique_responses"] == summary["requests_sent"] == 5
        assert summary["echo_success_ratio"] == 1
        assert summary["errors"] == summary["timeouts"] == 0
        assert summary["distributions"]["rtt_ms"]["count"] == 5
        assert summary["distributions"]["rssi_dbm"]["count"] == 0
        # Restart with the same identity, then interrupt continuous generation.
        client_command[client_command.index("--count") + 1] = "0"
        client = subprocess.Popen(
            client_command,
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            journals = sorted(results.glob("*client*/packets.csv"))
            if len(journals) == 2 and any(
                len(path.read_text().splitlines()) > 2
                for path in journals
                if path.parent != summaries[0].parent
            ):
                break
            assert client.poll() is None
            time.sleep(0.1)
        client.send_signal(signal.SIGINT)
        assert client.wait(timeout=10) == 0
        server.send_signal(signal.SIGTERM)
        assert server.wait(timeout=10) == 0
        server_summary = json.loads(
            next(results.glob("*server*/summary.json")).read_text()
        )
        assert server_summary["requests_received"] >= 5
        assert server_summary["responses_sent"] == server_summary["requests_received"]
        metadata = [
            json.loads(path.read_text())
            for path in results.glob("*client*/metadata.json")
        ]
        assert len(metadata) == 2
        assert metadata[0]["local_destination"] == metadata[1]["local_destination"]
    finally:
        for process in (client, server):
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        server_output.close()


def test_shared_daemon_survives_application_shutdown(tmp_path):
    from uuid import uuid4

    config = tmp_path / "rns"
    config.mkdir()
    instance = f"mesh-test-{uuid4().hex}"
    (config / "config").write_text(
        f"[reticulum]\n  share_instance = Yes\n  instance_name = {instance}\n"
        "[logging]\n  loglevel = 2\n" + STAMPS + "[interfaces]\n"
    )
    daemon_output = (tmp_path / "daemon.out").open("w")
    daemon = subprocess.Popen(
        [sys.executable, "-m", "RNS.Utilities.rnsd", "--config", str(config)],
        stdout=daemon_output,
        stderr=subprocess.STDOUT,
    )
    app = None
    app_output = (tmp_path / "app.out").open("w+")
    try:
        deadline = time.monotonic() + 15
        while not (config / "storage" / "transport_identity").exists():
            assert daemon.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.1)
        time.sleep(0.5)
        # Use the official authenticated RPC client; a raw probe can interrupt
        # the daemon's authentication exchange and is not a health check.
        status_command = [
            sys.executable,
            "-m",
            "RNS.Utilities.rnstatus",
            "--config",
            str(config),
        ]
        status = subprocess.run(status_command, capture_output=True, timeout=10)
        assert status.returncode == 0, status.stderr
        app = subprocess.Popen(
            [
                sys.executable,
                str(ROOT / "main.py"),
                "server",
                "--rns-config-dir",
                str(config),
                "--identity-path",
                str(tmp_path / "app.identity"),
                "--results-dir",
                str(tmp_path / "results"),
                "--no-monitoring",
            ],
            stdout=app_output,
            stderr=subprocess.STDOUT,
            cwd=ROOT,
        )
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            app_output.seek(0)
            output = app_output.read()
            assert app.poll() is None, output
            if "Server destination:" in output:
                break
            time.sleep(0.1)
        else:
            pytest.fail(output)
        app.send_signal(signal.SIGTERM)
        assert app.wait(timeout=10) == 0
        assert daemon.poll() is None
        status = subprocess.run(status_command, capture_output=True, timeout=10)
        assert status.returncode == 0, status.stderr
    finally:
        for process in (app, daemon):
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        daemon_output.close()
        app_output.close()
