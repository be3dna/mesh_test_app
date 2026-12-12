"""Validated TOML configuration with CLI overrides."""

import argparse
import math
import re
import tomllib
from dataclasses import asdict, dataclass, fields


@dataclass
class Application:
    node_id: str = "node-01"
    results_dir: str = "./results"
    log_level: str = "INFO"


@dataclass
class Reticulum:
    config_dir: str = "~/.reticulum"
    identity_path: str = "./identity"
    app_name: str = "meshbenchmark"
    announce_interval_sec: float = 60.0
    connect_timeout_sec: float = 60.0


@dataclass
class Benchmark:
    interval_sec: float = 10.0
    timeout_sec: float = 30.0
    payload_size: int = 32
    count: int = 100
    shutdown_grace_sec: float = 30.0


@dataclass
class Monitoring:
    enabled: bool = True
    interval_sec: float = 5.0


@dataclass
class Statistics:
    save_interval_sec: float = 300.0
    flush_interval_sec: float = 1.0


@dataclass
class Config:
    application: Application
    reticulum: Reticulum
    benchmark: Benchmark
    monitoring: Monitoring
    statistics: Statistics

    def to_dict(self) -> dict:
        return {**asdict(self), "transport": {"type": "reticulum"}}


def load_config(path: str | None = None) -> Config:
    raw = {}
    if path:
        with open(path, "rb") as source:
            raw = tomllib.load(source)
    classes = {
        "application": Application,
        "reticulum": Reticulum,
        "benchmark": Benchmark,
        "monitoring": Monitoring,
        "statistics": Statistics,
    }
    if set(raw) - set(classes) - {"transport"}:
        raise ValueError("Unknown configuration section")
    transport = raw.get("transport", {})
    if not isinstance(transport, dict) or set(transport) - {"type"}:
        raise ValueError("Invalid [transport] section")
    if transport.get("type", "reticulum") != "reticulum":
        raise ValueError("Only transport.type = 'reticulum' is supported")
    sections = {}
    for name, cls in classes.items():
        values = raw.get(name, {})
        if not isinstance(values, dict) or set(values) - {f.name for f in fields(cls)}:
            raise ValueError(f"Invalid keys in [{name}]")
        default = cls()
        for key, value in values.items():
            expected = type(getattr(default, key))
            if key.endswith("_sec"):
                valid = type(value) in (float, int) and math.isfinite(value)
            else:
                valid = type(value) is expected
            if not valid:
                raise ValueError(f"Invalid type for {name}.{key}")
        sections[name] = cls(**values)
    config = Config(**sections)
    validate(config)
    return config


def validate(config: Config) -> None:
    if not re.fullmatch(r"[A-Za-z0-9_-]+", config.application.node_id):
        raise ValueError("node_id must contain only letters, digits, '_' or '-'")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", config.reticulum.app_name):
        raise ValueError("app_name must be one non-empty RNS name component")
    if config.application.log_level not in {
        "DEBUG",
        "INFO",
        "WARNING",
        "ERROR",
        "CRITICAL",
    }:
        raise ValueError("Invalid log_level")
    for section in (
        config.reticulum,
        config.benchmark,
        config.monitoring,
        config.statistics,
    ):
        for key, value in vars(section).items():
            if key.endswith("_sec") and (not math.isfinite(value) or value <= 0):
                raise ValueError(f"{key} must be finite and positive")
    if not 0 <= config.benchmark.count < 2**64:
        raise ValueError("count must be in [0, 2**64)")
    if config.benchmark.payload_size < 0:
        raise ValueError("payload_size must be nonnegative")
    if not config.application.results_dir or not config.reticulum.identity_path:
        raise ValueError("Results directory and identity path cannot be empty")


def parse_args(argv: list[str] | None = None) -> tuple[argparse.Namespace, Config]:
    parser = argparse.ArgumentParser(
        description="Mesh Benchmark: application echo over RNS"
    )
    parser.add_argument("mode", choices=("server", "client"))
    parser.add_argument("--config", help="Application TOML (separate from RNS config)")
    parser.add_argument("--destination", help="Server destination hash (32 hex digits)")
    for option in (
        "node-id",
        "results-dir",
        "log-level",
        "rns-config-dir",
        "identity-path",
        "app-name",
    ):
        parser.add_argument(f"--{option}")
    for option in ("count", "payload-size"):
        parser.add_argument(f"--{option}", type=int)
    for option in (
        "interval",
        "timeout",
        "shutdown-grace",
        "announce-interval",
        "connect-timeout",
        "monitor-interval",
        "save-interval",
    ):
        parser.add_argument(f"--{option}", type=float)
    parser.add_argument("--no-monitoring", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        mappings = {
            "application": {
                "node_id": "node_id",
                "results_dir": "results_dir",
                "log_level": "log_level",
            },
            "reticulum": {
                "config_dir": "rns_config_dir",
                "identity_path": "identity_path",
                "app_name": "app_name",
                "announce_interval_sec": "announce_interval",
                "connect_timeout_sec": "connect_timeout",
            },
            "benchmark": {
                "count": "count",
                "interval_sec": "interval",
                "timeout_sec": "timeout",
                "payload_size": "payload_size",
                "shutdown_grace_sec": "shutdown_grace",
            },
            "monitoring": {"interval_sec": "monitor_interval"},
            "statistics": {"save_interval_sec": "save_interval"},
        }
        for section, mapping in mappings.items():
            for field, argument in mapping.items():
                if (value := getattr(args, argument)) is not None:
                    setattr(getattr(config, section), field, value)
        if args.no_monitoring:
            config.monitoring.enabled = False
        validate(config)
        if args.mode == "client" and not re.fullmatch(
            r"[0-9a-fA-F]{32}", args.destination or ""
        ):
            raise ValueError("Client requires --destination with 32 hex digits")
    except (ValueError, OSError, TypeError) as error:
        parser.error(str(error))
    return args, config
