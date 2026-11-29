import json

from main import main


def test_startup_failure_still_produces_results(tmp_path):
    results = tmp_path / "results"
    assert (
        main(
            [
                "server",
                "--results-dir",
                str(results),
                "--rns-config-dir",
                str(tmp_path / "missing-rns"),
            ]
        )
        == 1
    )
    session = next(results.iterdir())
    assert {path.name for path in session.iterdir()} == {
        "app.log",
        "packets.csv",
        "system.csv",
        "summary.json",
        "metadata.json",
    }
    summary = json.loads((session / "summary.json").read_text())
    metadata = json.loads((session / "metadata.json").read_text())
    assert summary["errors"] == 1
    assert summary["session_id"] == metadata["session_id"]
