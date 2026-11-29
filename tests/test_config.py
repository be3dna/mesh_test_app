import pytest

from config import load_config, parse_args


def test_cli_overrides(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("[benchmark]\ncount=10\npayload_size=7\n")
    args, config = parse_args(
        [
            "client",
            "--config",
            str(path),
            "--destination",
            "a" * 32,
            "--count",
            "0",
            "--interval",
            "0.1",
            "--no-monitoring",
        ]
    )
    assert config.benchmark.count == 0
    assert config.benchmark.payload_size == 7
    assert config.benchmark.interval_sec == 0.1
    assert not config.monitoring.enabled


@pytest.mark.parametrize(
    "text",
    [
        "[benchmark]\ncount=-1",
        "[benchmark]\ncount=true",
        "[benchmark]\ntimeout_sec=nan",
        "[benchmark]\ninterval_sec=0",
        '[application]\nnode_id="../bad"',
        '[transport]\ntype="meshcore"',
        '[monitoring]\nenabled="false"',
        "[typo]\ncount=1",
    ],
)
def test_invalid_config(tmp_path, text):
    path = tmp_path / "bad.toml"
    path.write_text(text)
    with pytest.raises(ValueError):
        load_config(str(path))
