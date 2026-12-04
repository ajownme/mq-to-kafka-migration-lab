from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCENARIOS = ROOT / "scenarios" / "incident-scenarios.yaml"


@pytest.fixture(scope="session")
def scenarios_path():
    return SCENARIOS


@pytest.fixture(scope="session")
def snapshots_dir(tmp_path_factory):
    from migration_lab.cli import main
    out = tmp_path_factory.mktemp("snaps")
    main(["gen-snapshots", "--scenarios", str(SCENARIOS), "--out", str(out)])
    return out
