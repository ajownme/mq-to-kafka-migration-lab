from __future__ import annotations

from pathlib import Path

import yaml


def load_spec(path: str | Path) -> dict:
    return yaml.safe_load(Path(path).read_text())


def expand(spec: dict) -> list[dict]:
    """Flatten variants into one dict per runnable scenario."""
    out = []
    for sc in spec["scenarios"]:
        base = {k: v for k, v in sc.items() if k != "variants"}
        if "variants" not in sc:
            out.append({**base, "base_id": sc["id"], "facts": sc.get("facts", {})})
            continue
        for v in sc["variants"]:
            merged = {**base, **v, "base_id": sc["id"]}
            merged["title"] = f'{sc["title"]} [{v.get("label", v["id"])}]'
            out.append(merged)
    return out


def snapshot_name(scn: dict) -> str:
    name = scn["capture"]["snapshot"]
    if "{variant}" in name:
        name = name.replace("{variant}", scn["id"].split("-")[-1])
    return name


def flat_signals(required: list) -> set[str]:
    """All signal names in `required_signals`; an entry may be a list of alternatives."""
    return {s for r in required for s in (r if isinstance(r, list) else [r])}
