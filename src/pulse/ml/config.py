"""The model configuration (config/models/fraud.yaml), importable without the training stack.

The decision service only needs model names to load a champion; importing `pulse.ml.bootstrap` would pull
scikit-learn and pyarrow into every service process (and container image).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

MODEL_CONFIG = Path(__file__).resolve().parents[3] / "config" / "models" / "fraud.yaml"


def model_config(path: Path = MODEL_CONFIG) -> dict[str, Any]:
    return dict(yaml.safe_load(path.read_text()))
