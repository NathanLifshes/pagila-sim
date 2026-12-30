"""Tests for CLI commands and WorkloadEngine operation selection and state."""

from pathlib import Path
from unittest.mock import MagicMock

from typer.testing import CliRunner

from pagila_sim.cli import app as cli_app
from pagila_sim.config import OperationWeights, Settings
from pagila_sim.engine import WorkloadEngine


def test_cli_profiles_command() -> None:
    runner = CliRunner()
    result = runner.invoke(cli_app, ["profiles"])
    assert result.exit_code == 0
    assert "steady" in result.stdout
    assert "ramp_up" in result.stdout
    assert "spike" in result.stdout


def test_engine_initial_state_and_weighted_selection() -> None:
    profiles_dir = Path(__file__).resolve().parent.parent / "profiles"
    settings = Settings(SIM_PROFILES_DIR=profiles_dir, SIM_MAX_WORKERS=32)
    engine = WorkloadEngine(MagicMock(), settings)

    state = engine.get_state()
    assert state["status"] == "idle"
    assert state["controls"]["max_workers"] == 32

    engine.weights = OperationWeights(
        browse_films=0,
        check_inventory=0,
        checkout=100,
        return_rental=0,
        update_customer=0,
    )
    import random

    rng = random.Random(1)
    picked = {engine._pick_operation(rng) for _ in range(50)}
    assert picked == {"checkout"}
