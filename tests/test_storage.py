import csv
import json

from storage import Storage


def test_incremental_csv_and_atomic_summary(tmp_path):
    storage = Storage(str(tmp_path), "test")
    storage.packets.writerow(dict(sequence=3, direction="TX", status="sent"))
    storage.flush()
    with (storage.path / "packets.csv").open() as stream:
        assert list(csv.DictReader(stream))[0]["sequence"] == "3"
    storage.write_json("summary.json", {"requests_sent": 1})
    storage.write_json("summary.json", {"requests_sent": 2})
    assert json.loads((storage.path / "summary.json").read_text()) == {
        "requests_sent": 2
    }
    assert not (storage.path / "summary.json.tmp").exists()
    storage.close()


def test_sessions_are_distinct(tmp_path):
    first, second = Storage(str(tmp_path), "node"), Storage(str(tmp_path), "node")
    assert first.path != second.path
    first.close()
    second.close()
