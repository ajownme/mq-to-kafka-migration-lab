"""Event schema contract (P2): a file-based schema registry, a compatibility checker, and the
validators the consumers use at runtime.

    migration-lab contract-check          # CI: immutability, version compatibility, reader fit

Registry: `schemas/registry.yaml`. Each subject (event type) has:
- versions: the producer's (writer's) schemas. A published version is immutable; its sha256 is
  pinned in the registry, and the check fails if the file changes.
- compatibility: how versions must relate (BACKWARD, FORWARD, FULL, or *_TRANSITIVE).
- readers: what each consumer accepts (consumer-driven contracts). Every reader must be able to
  read every event the latest writer version allows, unless a waiver in the registry says why not.

Compatibility is "can `reader` read everything `writer` allows?", checked structurally over the
JSON Schema subset these schemas use (type, const, enum, required, properties,
additionalProperties, nested objects):
- a field the reader requires must be required by the writer;
- for a field both declare, every type and value the writer allows must be allowed by the reader;
- if the reader is closed (additionalProperties false), the writer may not have extra fields.
BACKWARD = the new version can read the old one, FORWARD = the old can read the new, FULL = both.
A field the reader declares but the writer does not is accepted (open content model); that is a
deliberate simplification, as in most JSON-schema registries.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parent / "schemas"
MODES = {"NONE", "BACKWARD", "FORWARD", "FULL", "BACKWARD_TRANSITIVE", "FORWARD_TRANSITIVE",
         "FULL_TRANSITIVE"}


def load(rel: str, root: Path = ROOT) -> dict:
    return json.loads((root / rel).read_text(encoding="utf-8"))


def sha256(rel: str, root: Path = ROOT) -> str:
    """Of the file with line endings normalized, so a Windows checkout hashes like CI."""
    return hashlib.sha256((root / rel).read_bytes().replace(b"\r\n", b"\n")).hexdigest()


def registry(root: Path = ROOT) -> dict:
    return yaml.safe_load((root / "registry.yaml").read_text(encoding="utf-8"))


@cache
def reader_validator(subject: str, reader: str) -> Draft202012Validator:
    """Compiled validator for what `reader` accepts on `subject` (used per event at runtime)."""
    schema = load(registry()["subjects"][subject]["readers"][reader])
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def first_error(v: Draft202012Validator, event: dict) -> str | None:
    err = next(iter(v.iter_errors(event)), None)
    if err is None:
        return None
    where = ".".join(str(p) for p in err.absolute_path) or "(event)"
    return f"{where}: {err.message}"


# ---- compatibility -----------------------------------------------------------------------------
def _values(s: dict) -> set | None:
    if "const" in s:
        return {json.dumps(s["const"])}
    if "enum" in s:
        return {json.dumps(v) for v in s["enum"]}
    return None                                    # any value


def _types(s: dict) -> set[str] | None:
    if "type" in s:
        return set(s["type"]) if isinstance(s["type"], list) else {s["type"]}
    vals = _values(s)
    if vals is None:
        return None
    names = {bool: "boolean", int: "integer", float: "number", str: "string", type(None): "null",
             dict: "object", list: "array"}
    return {names[type(json.loads(v))] for v in vals}


def _type_ok(reader: set[str], writer: set[str]) -> set[str]:
    """Writer types the reader does not accept (a number reader accepts integers)."""
    return {t for t in writer if t not in reader and not (t == "integer" and "number" in reader)}


def can_read(reader: dict, writer: dict, path: str = "") -> list[str]:
    """Problems that stop `reader` from reading every instance `writer` allows. Empty = compatible."""
    out: list[str] = []
    rt, wt = _types(reader), _types(writer)
    if rt is not None:
        if wt is None:
            out.append(f"{path or '(event)'}: writer allows any type, reader only {sorted(rt)}")
        elif bad := _type_ok(rt, wt):
            out.append(f"{path or '(event)'}: writer allows type {sorted(bad)}, reader does not")
    rv, wv = _values(reader), _values(writer)
    if rv is not None:
        if wv is None:
            out.append(f"{path or '(event)'}: writer allows any value, reader only "
                       f"{sorted(json.loads(v) for v in rv)}")
        elif bad := wv - rv:
            out.append(f"{path or '(event)'}: writer allows {sorted(json.loads(v) for v in bad)}, "
                       "reader does not")
    if "object" in (rt or set()) or "properties" in reader:
        rp, wp = reader.get("properties", {}), writer.get("properties", {})
        w_req = set(writer.get("required", []))
        for name in reader.get("required", []):
            if name not in w_req:
                out.append(f"{path + '.' if path else ''}{name}: reader requires it, writer "
                           + ("makes it optional" if name in wp else "does not define it"))
        for name in rp.keys() & wp.keys():
            out += can_read(rp[name], wp[name], f"{path + '.' if path else ''}{name}")
        if reader.get("additionalProperties") is False:
            for name in wp.keys() - rp.keys():
                out.append(f"{path + '.' if path else ''}{name}: writer may send it, closed reader "
                           "rejects it")
    return out


def version_problems(mode: str, versions: list[dict]) -> list[str]:
    """Problems between consecutive (or, for *_TRANSITIVE, all) versions under `mode`."""
    if mode == "NONE" or len(versions) < 2:
        return []
    out = []
    pairs = ([(i, j) for j in range(1, len(versions)) for i in range(j)] if mode.endswith("TRANSITIVE")
             else [(j - 1, j) for j in range(1, len(versions))])
    for i, j in pairs:
        old, new = versions[i], versions[j]
        if mode.startswith(("BACKWARD", "FULL")):
            out += [f"v{j + 1} cannot read v{i + 1} (BACKWARD): {p}" for p in can_read(new, old)]
        if mode.startswith(("FORWARD", "FULL")):
            out += [f"v{i + 1} cannot read v{j + 1} (FORWARD): {p}" for p in can_read(old, new)]
    return out


# ---- the CI check ------------------------------------------------------------------------------
@dataclass
class Report:
    errors: list[str] = field(default_factory=list)
    waived: list[str] = field(default_factory=list)
    ok: list[str] = field(default_factory=list)


def check(root: Path = ROOT) -> Report:
    reg, rep = registry(root), Report()
    waivers = {(w["subject"], w["reader"], w["path"]): w["reason"] for w in reg.get("waivers", [])}
    used_waivers = set()
    for subject, spec in reg["subjects"].items():
        mode = spec["compatibility"]
        if mode not in MODES:
            rep.errors.append(f"{subject}: unknown compatibility mode {mode}")
            continue
        nums = sorted(int(v) for v in spec["versions"])
        if nums != list(range(1, len(nums) + 1)):
            rep.errors.append(f"{subject}: versions must be 1..n without gaps, got {nums}")
        schemas = []
        for n in nums:
            v = spec["versions"][n]
            actual = sha256(v["file"], root)
            if actual != v["sha256"]:
                rep.errors.append(f"{subject} v{n}: published schema changed ({v['file']} sha256 "
                                  f"{actual}, registry pins {v['sha256']}). Add a new version instead.")
            schema = load(v["file"], root)
            Draft202012Validator.check_schema(schema)
            schemas.append(schema)
        probs = version_problems(mode, schemas)
        rep.errors += [f"{subject}: {p}" for p in probs]
        if not probs:
            rep.ok.append(f"{subject}: {len(schemas)} version(s), {mode}")
        for reader, rel in spec.get("readers", {}).items():
            rs = load(rel, root)
            Draft202012Validator.check_schema(rs)
            for p in can_read(rs, schemas[-1]):
                key = (subject, reader, p.split(":")[0])
                if key in waivers:
                    used_waivers.add(key)
                    rep.waived.append(f"{subject} -> {reader}: {p}  [waived: {waivers[key]}]")
                else:
                    rep.errors.append(f"{subject} -> {reader} cannot read v{nums[-1]}: {p}")
            if not any(k[:2] == (subject, reader) for k in used_waivers) and \
                    not any(e.startswith(f"{subject} -> {reader} ") for e in rep.errors):
                rep.ok.append(f"{subject} -> {reader}: reads v{nums[-1]}")
    for key in set(waivers) - used_waivers:
        rep.errors.append(f"stale waiver {key}: the incompatibility it excuses is gone; remove it")
    return rep
