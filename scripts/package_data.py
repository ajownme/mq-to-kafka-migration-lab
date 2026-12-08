"""Build the incident dataset release (docs/DATA-CONTRACT.md) into dist/data-v<N>/ and a zip.

    python scripts/package_data.py 1        # -> dist/incident-dataset-v1.zip
    gh release create data-v1 dist/incident-dataset-v1.zip --notes-file dist/data-v1/NOTES.md
"""
from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

CONTRACT_VERSION = 1
ROOT = Path(__file__).resolve().parents[1]


def main(version: str) -> None:
    out = ROOT / "dist" / f"data-v{version}"
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    subprocess.run([sys.executable, "-m", "migration_lab.cli", "gen-snapshots", "--out",
                    str(out / "snapshots")], check=True, cwd=ROOT, stdout=subprocess.DEVNULL)
    shutil.copy(ROOT / "scenarios" / "incident-scenarios.yaml", out)
    shutil.copytree(ROOT / "snapshots-live", out / "snapshots-live")
    if (ROOT / "snapshots-live-r2").is_dir():           # second live recording set (data-v1.2)
        shutil.copytree(ROOT / "snapshots-live-r2", out / "snapshots-live-r2")
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True,
                            cwd=ROOT, check=True).stdout.strip()
    files = sorted(p for p in out.rglob("*") if p.is_file())
    manifest = {"contract_version": CONTRACT_VERSION, "dataset_version": version,
                "source_repo": "mq-to-kafka-migration-lab", "source_commit": commit,
                "files": {p.relative_to(out).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                          for p in files}}
    (out / "MANIFEST.json").write_text(json.dumps(manifest, indent=2) + "\n")
    zip_base = ROOT / "dist" / f"incident-dataset-v{version}"
    shutil.make_archive(str(zip_base), "zip", out)
    print(f"{zip_base}.zip  ({len(files)} files, commit {commit[:7]})")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "1")
