import json

import pytest

from migration_lab.services import common


@pytest.fixture
def control(tmp_path, monkeypatch):
    path = tmp_path / "control.json"
    monkeypatch.setenv("CONTROL_PATH", str(path))
    monkeypatch.setitem(common._control, "t", float("-inf"))
    monkeypatch.setitem(common._control, "value", dict(common.CONTROL_DEFAULT))
    return path


def test_missing_file_gives_defaults(control):
    assert common.read_control() == common.CONTROL_DEFAULT


def test_cached_within_max_age_then_refreshed(control):
    control.write_text(json.dumps({"fail": True}))
    assert common.read_control()["fail"] is True
    control.write_text(json.dumps({"fail": False}))
    assert common.read_control(max_age_s=60)["fail"] is True     # still cached
    assert common.read_control(max_age_s=0)["fail"] is False     # refreshed


def test_half_written_file_keeps_last_good_value(control):
    control.write_text(json.dumps({"fail": True, "extra_latency_ms": 800}))
    assert common.read_control(max_age_s=0)["extra_latency_ms"] == 800
    control.write_text('{"fail": tr')                             # injector mid-write
    assert common.read_control(max_age_s=0)["extra_latency_ms"] == 800
