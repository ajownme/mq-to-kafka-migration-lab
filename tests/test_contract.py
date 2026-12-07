"""P2 schema contract: the registry passes, every producer emits what its schema allows, and the
check catches the changes a contract exists to catch (S06's drift among them)."""
import json
import random
import shutil

import pytest
import yaml
from jsonschema import Draft202012Validator

from migration_lab.contract import ROOT, can_read, check, load, sha256, version_problems
from migration_lab.services.common import envelope
from migration_lab.services.modern_app import pick_status
from migration_lab.services.modern_service import SchemaValidationError, error_class, parse


def writer(subject: str, n: int = 1) -> Draft202012Validator:
    return Draft202012Validator(load(f"{subject}/v{n}.json"))


def test_registry_passes_with_exactly_the_s07_waiver():
    rep = check()
    assert rep.errors == []
    assert len(rep.waived) == 1 and "payload.status" in rep.waived[0] and "archived" in rep.waived[0]


def test_producers_emit_what_their_schema_allows():
    legacy = envelope("legacy", "rec-1", 3)                      # legacy_app, delivery_test
    assert writer("legacy.record_updated").is_valid(legacy)
    rng = random.Random(1)
    for _ in range(50):                                          # modern_app.write, every status
        ev = envelope("modern", "rec-2", 4) | {"base_version": 3,
                                                 "payload": {"status": pick_status(rng, 0.5)}}
        assert writer("modern.record_updated", 2).is_valid(ev)


def test_s06_drift_violates_the_producer_contract():
    drifted = {**envelope("legacy", "rec-1", 3), "schema_version": 2}   # legacy_app under S06
    assert not writer("legacy.record_updated").is_valid(drifted)


def test_consumer_dead_letters_anything_outside_its_reader_schema():
    for bad in ({**envelope("legacy", "rec-1", 2), "schema_version": 2},
                {k: v for k, v in envelope("legacy", "rec-1", 2).items() if k != "entity_id"},
                {**envelope("legacy", "rec-1", 2), "version": "2"}):
        with pytest.raises(SchemaValidationError) as e:
            parse("legacy.events.v1", json.dumps(bad).encode())
        assert error_class(e.value) == "schema_validation"


# ---- the checker on changes, in a scratch copy of the registry ------------------------------
@pytest.fixture
def reg(tmp_path):
    root = tmp_path / "schemas"
    shutil.copytree(ROOT, root)
    return root


def add_version(root, subject: str, schema: dict) -> None:
    r = yaml.safe_load((root / "registry.yaml").read_text())
    n = len(r["subjects"][subject]["versions"]) + 1
    rel = f"{subject}/v{n}.json"
    (root / rel).write_text(json.dumps(schema, indent=2))
    r["subjects"][subject]["versions"][n] = {"file": rel, "sha256": sha256(rel, root)}
    (root / "registry.yaml").write_text(yaml.safe_dump(r))


def v1(subject="legacy.record_updated") -> dict:
    return load(f"{subject}/v1.json")


def test_s06_as_a_registered_v2_fails_both_directions(reg):
    s = v1()
    s["properties"]["schema_version"] = {"const": 2}
    add_version(reg, "legacy.record_updated", s)
    errors = check(reg).errors
    assert any("FORWARD" in e and "schema_version" in e for e in errors)    # old consumers break
    assert any("BACKWARD" in e and "schema_version" in e for e in errors)
    assert any("modern-service cannot read v2" in e for e in errors)


def test_adding_an_optional_field_is_compatible(reg):
    s = v1()
    s["properties"]["correlation_id"] = {"type": "string"}
    add_version(reg, "legacy.record_updated", s)
    assert check(reg).errors == []


def test_adding_a_required_field_breaks_backward(reg):
    s = v1()
    s["properties"]["tenant"] = {"type": "string"}
    s["required"] = [*s["required"], "tenant"]
    add_version(reg, "legacy.record_updated", s)
    assert any("BACKWARD" in e and "tenant" in e for e in check(reg).errors)


def test_dropping_a_required_field_breaks_forward_and_the_reader(reg):
    s = v1()
    s["required"] = [f for f in s["required"] if f != "entity_id"]
    add_version(reg, "legacy.record_updated", s)
    errors = check(reg).errors
    assert any("FORWARD" in e and "entity_id" in e for e in errors)
    assert any("modern-service cannot read v2: entity_id" in e for e in errors)


def test_editing_a_published_version_is_refused(reg):
    p = reg / "legacy.record_updated" / "v1.json"
    p.write_text(p.read_text().replace('"minimum": 1', '"minimum": 0'))
    assert any("published schema changed" in e for e in check(reg).errors)


def test_stale_waiver_is_an_error(reg):
    r = yaml.safe_load((reg / "registry.yaml").read_text())
    r["waivers"].append({"subject": "legacy.record_updated", "reader": "modern-service",
                         "path": "ts", "reason": "nothing to excuse"})
    (reg / "registry.yaml").write_text(yaml.safe_dump(r))
    assert any("stale waiver" in e for e in check(reg).errors)


def test_can_read_types_and_values():
    assert can_read({"type": "number"}, {"type": "integer"}) == []
    assert can_read({"type": "integer"}, {"type": "number"})
    assert can_read({"enum": ["a", "b"]}, {"const": "a"}) == []
    assert can_read({"enum": ["a"]}, {"type": "string"})
    closed = {"type": "object", "properties": {"a": {}}, "additionalProperties": False}
    assert can_read(closed, {"type": "object", "properties": {"a": {}, "b": {}}})


def test_non_transitive_mode_checks_neighbours_only():
    a = {"type": "object", "properties": {"x": {"enum": [1, 2]}}}
    b = {"type": "object", "properties": {"x": {"enum": [1, 2]}}}
    c = {"type": "object", "properties": {"x": {"enum": [1]}}}
    assert version_problems("FORWARD", [a, b, c]) == []                       # old reads new
    assert version_problems("BACKWARD", [a, b, c])                            # c cannot read b
    assert len(version_problems("BACKWARD_TRANSITIVE", [a, b, c])) == 2       # c vs a and b
