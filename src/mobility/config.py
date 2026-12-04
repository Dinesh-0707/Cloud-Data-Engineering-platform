"""Configuration loading with ${VAR:-default} environment substitution."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def substitute_env(value: Any) -> Any:
    """Recursively replace ${VAR} / ${VAR:-default} placeholders in strings."""
    if isinstance(value, str):

        def _replace(match: re.Match[str]) -> str:
            var, default = match.group(1), match.group(2)
            resolved = os.environ.get(var, default)
            if resolved is None:
                raise KeyError(f"Environment variable {var} is not set and has no default")
            return resolved

        return _ENV_PATTERN.sub(_replace, value)
    if isinstance(value, dict):
        return {k: substitute_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute_env(v) for v in value]
    return value


@dataclass(frozen=True)
class Config:
    data: dict[str, Any]

    @property
    def project(self) -> str:
        return self.data["project"]

    @property
    def env(self) -> str:
        return self.data.get("env", "local")

    @property
    def lake_root(self) -> str:
        return self.data["lake"]["root"]

    @property
    def catalog(self) -> str | None:
        return self.data.get("catalog") or None

    def source(self, name: str) -> dict[str, Any]:
        try:
            return self.data["sources"][name]
        except KeyError as exc:
            raise KeyError(f"Unknown source '{name}' in pipeline config") from exc

    @property
    def quality(self) -> dict[str, Any]:
        return self.data.get("quality", {})

    @property
    def cost(self) -> dict[str, Any]:
        return self.data.get("cost", {})


def load_config(path: str | Path | None = None) -> Config:
    """Load config from `path`, $MOBILITY_CONFIG, or the packaged default."""
    path = path or os.environ.get("MOBILITY_CONFIG")
    if path:
        text = Path(path).read_text()
    else:
        text = resources.files("mobility.conf").joinpath("pipeline.yaml").read_text()
    return Config(substitute_env(yaml.safe_load(text)))
