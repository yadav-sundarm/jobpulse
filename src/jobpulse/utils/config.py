from __future__ import annotations
import os
from functools import lru_cache
from pathlib import Path
import yaml

_DEFAULT_CONFIG = Path(__file__).resolve().parents[3] / "config"
_DEFAULT_DATA = Path(__file__).resolve().parents[3] / "data"


def config_dir() -> Path:
    return Path(os.getenv("JOBPULSE_CONFIG_DIR", _DEFAULT_CONFIG))


def data_dir() -> Path:
    return Path(os.getenv("JOBPULSE_DATA_DIR", _DEFAULT_DATA))


@lru_cache(maxsize=None)
def load_yaml(name: str) -> dict:
    with open(config_dir() / name, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)
