"""Tests for YAML load profile loading and validation."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from pagila_sim.config import LoadProfile, OperationWeights, list_profiles, load_profile

PROFILES_DIR = Path(__file__).resolve().parent.parent / "profiles"


def test_builtin_profiles_load_cleanly() -> None:
    profiles = list_profiles(PROFILES_DIR)
    names = {p.name for p in profiles}
    assert {"steady", "ramp_up", "spike"}.issubset(names)

    steady = load_profile("steady", PROFILES_DIR)
    assert steady.mode == "steady"
    assert steady.workers > 0
    assert steady.distribution == "skewed"

    ramp = load_profile("ramp_up", PROFILES_DIR)
    assert ramp.mode == "ramp_up"
    assert len(ramp.phases) >= 3


def test_weights_require_positive_total() -> None:
    with pytest.raises(ValidationError):
        OperationWeights(
            browse_films=0,
            check_inventory=0,
            checkout=0,
            return_rental=0,
            update_customer=0,
        )


def test_profile_duration_syncs_from_phases_when_zero() -> None:
    p = LoadProfile(
        name="custom_ramp",
        mode="ramp_up",
        duration_seconds=0,
        phases=[
            {"name": "p1", "duration_seconds": 15, "workers": 2, "think_time_ms": 10},
            {"name": "p2", "duration_seconds": 25, "workers": 6, "think_time_ms": 0},
        ],
    )
    assert p.duration_seconds == 40
