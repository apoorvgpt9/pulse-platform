"""The model registry (MLflow, ADR 0014): versions, aliases and the approval gate.

Every trained candidate is registered, passed or not, with its SHA-256, model card, evaluation and drift
baseline as artifacts and its gate result as tags, so the audit trail is complete. Aliases are the
lifecycle (MLflow deprecated stages in favour of aliases): ``challenger`` (scored in shadow on live traffic)
and ``champion`` (decides). The registry refuses to point either alias at a version whose gate failed.
Decision services download a version's exact bytes into the local model cache and verify the SHA-256.
"""

from __future__ import annotations

import contextlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from pulse.common.config import profile
from pulse.decision.model import ModelMeta, ModelStore

ALIASES = ("champion", "challenger")


class GateRefusedError(RuntimeError):
    """An alias was requested for a version that did not pass the approval gate."""


class Registry:
    def __init__(self, uri: str | None = None) -> None:
        self.uri = uri or str(profile()["mlflow"]["tracking_uri"])
        mlflow.set_tracking_uri(self.uri)
        self.client = MlflowClient(self.uri)

    def register(self, name: str, model_text: str, *, sha256: str, card: dict[str, Any], evaluation: dict[str, Any],
                 reference: dict[str, Any], params: dict[str, Any], passed: bool, reasons: list[str],
                 experiment: str = "pulse-fraud") -> str:  # fmt: skip
        """Log a run with the artifacts and register it as a new model version; returns the version."""
        mlflow.set_experiment(experiment)
        with mlflow.start_run(run_name=f"{name}-{sha256[:12]}") as run, tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            (d / "model.txt").write_text(model_text)
            (d / "model_card.json").write_text(json.dumps(card, indent=2, default=str))
            (d / "evaluation.json").write_text(json.dumps(evaluation, indent=2, default=str))
            (d / "reference.json").write_text(json.dumps(reference))
            mlflow.log_params({k: str(v) for k, v in params.items()})
            mlflow.log_metrics({k: float(v) for k, v in evaluation.items() if isinstance(v, int | float)})
            mlflow.set_tags({"sha256": sha256, "gate": "passed" if passed else "failed"})
            mlflow.log_artifacts(str(d), artifact_path="model")
            source = f"{run.info.artifact_uri}/model"
            run_id = run.info.run_id
        with contextlib.suppress(MlflowException):  # already exists
            self.client.create_registered_model(name)
        mv = self.client.create_model_version(
            name, source=source, run_id=run_id,
            tags={"sha256": sha256, "gate": "passed" if passed else "failed", "gate_reasons": "; ".join(reasons)},
        )  # fmt: skip
        return str(mv.version)

    def find(self, name: str, sha256: str) -> str | None:
        """The version already registered with these exact bytes, if any (training is deterministic)."""
        try:
            for mv in self.client.search_model_versions(f"name = '{name}'"):
                if mv.tags.get("sha256") == sha256:
                    return str(mv.version)
        except MlflowException:
            return None
        return None

    def set_alias(self, name: str, alias: str, version: str) -> None:
        if alias not in ALIASES:
            raise ValueError(f"unknown alias {alias}")
        mv = self.client.get_model_version(name, version)
        if mv.tags.get("gate") != "passed":
            raise GateRefusedError(f"{name} v{version} did not pass the approval gate: {mv.tags.get('gate_reasons')}")
        self.client.set_registered_model_alias(name, alias, version)

    def alias(self, name: str, alias: str) -> str | None:
        try:
            return str(self.client.get_model_version_by_alias(name, alias).version)
        except MlflowException:
            return None

    def tags(self, name: str, version: str) -> dict[str, str]:
        return dict(self.client.get_model_version(name, version).tags)

    def fetch(self, name: str, version: str, store: ModelStore | None = None) -> ModelMeta:
        """Make the version's exact bytes available in the local model cache (verified by SHA-256)."""
        st = store or ModelStore()
        target = st.root / name / version
        mv = self.client.get_model_version(name, version)
        if not (target / "meta.json").exists():
            with tempfile.TemporaryDirectory() as tmp:
                local = Path(mlflow.artifacts.download_artifacts(artifact_uri=str(mv.source), dst_path=tmp))
                text = (local / "model.txt").read_text()
                card = json.loads((local / "model_card.json").read_text())
                reference = (local / "reference.json").read_text()
                st.put(name, version, text, features=card["features"], params=card.get("params", {}),
                       metrics=card.get("evaluation", {}))  # fmt: skip
                (target / "reference.json").write_text(reference)
        meta = st.meta(name, version)
        if meta.sha256 != mv.tags.get("sha256"):
            raise ValueError(f"{name} v{version}: cached bytes do not match the registered SHA-256")
        st.model_text(name, version)  # re-verifies the file itself
        return meta
