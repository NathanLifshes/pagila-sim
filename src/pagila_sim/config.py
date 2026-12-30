"""Application settings and YAML load profile models."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables and .env."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql://postgres:postgres@pg-lab-db:5432/pagila",
        alias="DATABASE_URL",
    )
    sim_port: int = Field(default=8080, alias="SIM_PORT")
    sim_max_workers: int = Field(default=64, ge=1, le=256, alias="SIM_MAX_WORKERS")
    sim_profiles_dir: Path = Field(default=Path("profiles"), alias="SIM_PROFILES_DIR")
    sim_exports_dir: Path = Field(default=Path("exports"), alias="SIM_EXPORTS_DIR")
    telemetry_interval_seconds: float = Field(
        default=2.0,
        ge=0.5,
        le=30.0,
        alias="SIM_TELEMETRY_INTERVAL",
    )
    tmdb_api_key: str = Field(default="", alias="TMDB_API_KEY")
    catalog_fetch_concurrency: int = Field(
        default=8,
        ge=1,
        le=20,
        alias="CATALOG_FETCH_CONCURRENCY",
    )


class OperationWeights(BaseModel):
    """Relative execution weights for the five core Pagila OLTP flows."""

    browse_films: int = Field(default=45, ge=0)
    check_inventory: int = Field(default=25, ge=0)
    checkout: int = Field(default=15, ge=0)
    return_rental: int = Field(default=10, ge=0)
    update_customer: int = Field(default=5, ge=0)

    @model_validator(mode="after")
    def validate_positive_total(self) -> OperationWeights:
        total = (
            self.browse_films
            + self.check_inventory
            + self.checkout
            + self.return_rental
            + self.update_customer
        )
        if total <= 0:
            raise ValueError("At least one operation weight must be greater than zero.")
        return self

    def as_dict(self) -> dict[str, int]:
        return {
            "browse_films": self.browse_films,
            "check_inventory": self.check_inventory,
            "checkout": self.checkout,
            "return_rental": self.return_rental,
            "update_customer": self.update_customer,
        }


class LoadPhase(BaseModel):
    """A single timed phase within a ramp-up or spike profile."""

    name: str
    duration_seconds: int = Field(gt=0)
    workers: int = Field(ge=1, le=256)
    think_time_ms: int = Field(default=0, ge=0)


class LoadProfile(BaseModel):
    """Complete workload profile configuration."""

    name: str = "custom"
    description: str = ""
    label: str = ""
    mode: Literal["steady", "ramp_up", "spike"] = "steady"
    duration_seconds: int = Field(default=120, ge=0)
    workers: int = Field(default=8, ge=1, le=256)
    think_time_ms: int = Field(default=40, ge=0)
    distribution: Literal["skewed", "uniform"] = "skewed"
    zipf_exponent: float = Field(default=1.15, ge=1.01, le=3.0)
    weights: OperationWeights = Field(default_factory=OperationWeights)
    phases: list[LoadPhase] = Field(default_factory=list)

    @model_validator(mode="after")
    def sync_phase_duration(self) -> LoadProfile:
        if self.phases and self.duration_seconds == 0:
            self.duration_seconds = sum(p.duration_seconds for p in self.phases)
        return self


class LiveControlUpdate(BaseModel):
    """Partial runtime control update sent from the Web UI dashboard."""

    workers: int | None = Field(default=None, ge=1, le=256)
    think_time_ms: int | None = Field(default=None, ge=0, le=10000)
    distribution: Literal["skewed", "uniform"] | None = None
    zipf_exponent: float | None = Field(default=None, ge=1.01, le=3.0)
    weights: OperationWeights | None = None


class SpikeRequest(BaseModel):
    """On-demand burst/spike triggered from the Web UI."""

    workers: int = Field(default=24, ge=1, le=256)
    duration_seconds: int = Field(default=20, ge=3, le=300)
    think_time_ms: int = Field(default=0, ge=0, le=5000)


class CatalogImportRequest(BaseModel):
    """Request payload for the standalone real-movie & actor Catalog ETL workload."""

    source: Literal["tmdb", "wikidata"] = "tmdb"
    count: int = Field(default=50, ge=1, le=5000)
    year_from: int = Field(default=2020, ge=1901, le=2155)
    year_to: int = Field(default=2026, ge=1901, le=2155)
    max_actors_per_film: int = Field(default=8, ge=1, le=30)
    copies_per_store: int = Field(default=2, ge=1, le=20)
    load_workers: int = Field(default=4, ge=1, le=16)
    auto_load: bool = True

    @model_validator(mode="after")
    def validate_year_range(self) -> CatalogImportRequest:
        if self.year_from > self.year_to:
            raise ValueError("year_from must be less than or equal to year_to.")
        return self


class CatalogLoadRequest(BaseModel):
    """Request payload for promoting staged catalog rows into public.* tables."""

    batch_id: int | None = None
    load_workers: int = Field(default=4, ge=1, le=16)


def load_profile(name_or_path: str | Path, profiles_dir: Path) -> LoadProfile:
    """Load a YAML load profile by name (e.g. 'steady') or explicit path."""
    candidate = Path(name_or_path)
    if not candidate.exists():
        candidate = profiles_dir / f"{name_or_path}.yaml"
    if not candidate.exists():
        candidate = profiles_dir / f"{name_or_path}.yml"
    if not candidate.exists():
        raise FileNotFoundError(
            f"Profile '{name_or_path}' not found in '{profiles_dir}'."
        )

    raw = yaml.safe_load(candidate.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Profile '{candidate}' must contain a YAML mapping.")
    raw.setdefault("name", candidate.stem)
    return LoadProfile.model_validate(raw)


def list_profiles(profiles_dir: Path) -> list[LoadProfile]:
    """Return all valid YAML profiles found in profiles_dir."""
    if not profiles_dir.exists():
        return []
    profiles: list[LoadProfile] = []
    for path in sorted(profiles_dir.glob("*.y*ml")):
        try:
            profiles.append(load_profile(path, profiles_dir))
        except Exception:
            continue
    return profiles
