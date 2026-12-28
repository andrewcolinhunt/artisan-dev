"""Secret-safe pending rows, executed evidence, cache reuse, and resumed results."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from functools import partial
from pathlib import Path

import polars as pl
import pytest
from fixtures.composition_operations import Transform
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner
from pydantic import BaseModel, SecretStr

from artisan.operations.base import OperationDefinition
from artisan.operations.curator import IngestCSV
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import ArtifactResult, CSVArtifact, StorageConfig, TablePath
from artisan.schemas.orchestration.step_lifecycle import (
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage import ArtifactStore


class DurableCurator(OperationDefinition):
    name = "durable_configuration_curator"

    class Params(BaseModel):
        """Public curator configuration.

        Attributes:
            label: Public diagnostic.
            fail: Whether authored execution fails.
        """

        label: str = "public value"
        fail: bool = False

    params: Params = Params()

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        value = os.environ["DURABLE_API_KEY"]
        if self.params.fail:
            message = f"failed with {value}"
            raise RuntimeError(message)
        result = ArtifactResult(metadata={"alias": value, "public": self.params.label})
        result.add_artifact(
            "actual",
            CSVArtifact.draft(value.encode(), "original.txt", step_number),
            sources={},
        )
        return result


def _manager(tmp_path: Path) -> PipelineManager:
    return PipelineManager.create(
        "durable_config",
        str(tmp_path / "durable-store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
        preserve_staging=True,
        storage=StorageConfig(options={"token": "durable-storage-secret"}),
    )


def _rows(manager: PipelineManager, table: str) -> pl.DataFrame:
    path = Path(manager.config.delta_root) / table
    return pl.read_delta(path) if path.exists() else pl.DataFrame()


@pytest.mark.parametrize("outcome", ["success", "failure", "skip", "cancel"])
def test_initial_pending_row_and_every_terminal_copy_are_safe(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with _manager(tmp_path) as manager:
        raw = "durable-nested-plaintext"
        monkeypatch.setenv("DURABLE_API_KEY", raw)
        if outcome == "cancel":
            manager.cancel()
        create = RetainedStepTracker.create_attempt
        observed: list[str] = []
        resource_secret = "durable-runner-extra-secret"

        def create_attempt(
            self: RetainedStepTracker, record: StepStartRecord
        ) -> StepState:
            state = create(self, record)
            pending = _rows(manager, TablePath.STEPS).filter(
                pl.col("step_run_id") == record.step_run_id
            )
            assert pending["status"].to_list() == ["pending"]
            for secret in (raw, resource_secret, "durable-storage-secret"):
                assert secret not in str(pending.to_dicts())
            options = json.loads(pending["compute_options_json"][0])
            assert options["dynamic_output_roles"] is True
            assert options["application_modules"] == []
            observed.append(record.params_json)
            return state

        monkeypatch.setattr(RetainedStepTracker, "create_attempt", create_attempt)
        result = manager.run(
            DurableCurator,
            inputs=[] if outcome == "skip" else None,
            params={"fail": outcome == "failure"},
            runner_resources={"extra": {"api_token": resource_secret}},
            step_runner=NativePipelineRunner(pipeline_store(manager)),
        )
        assert (
            result.status
            == {
                "success": StepStatus.SUCCEEDED,
                "failure": StepStatus.FAILED,
                "skip": StepStatus.SKIPPED,
                "cancel": StepStatus.CANCELLED,
            }[outcome]
        ), result.error
        rows = _rows(manager, TablePath.STEPS)
        assert observed
        attempt_rows = rows.filter(pl.col("step_run_id") == result.step_run_id)
        assert set(attempt_rows["params_json"]) == set(observed)
        assert len(set(observed)) == 1
        for secret in (raw, resource_secret, "durable-storage-secret"):
            assert secret not in str(rows.to_dicts())
            assert secret not in str(_rows(manager, TablePath.EXECUTIONS).to_dicts())
        for evidence in Path(manager.config.staging_root).rglob("executions.parquet"):
            assert raw not in str(pl.read_parquet(evidence).to_dicts())
        if outcome == "success":
            assert result.metadata["alias"] == "<redacted>"
            assert result.metadata["public"] == "public value"
            assert _rows(manager, "artifacts/csvs")["content"].to_list() == [
                raw.encode()
            ]
        assert raw not in caplog.text
        for document in Path(manager.config.delta_root).rglob("*.json"):
            assert raw not in document.read_text()
    assert manager.log_path is not None
    assert raw not in Path(manager.log_path).read_text()


def test_redacted_metadata_survives_cache_and_reopen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DURABLE_API_KEY", "durable-reused-plaintext")
    with _manager(tmp_path) as manager:
        first = manager.run(
            DurableCurator,
            step_runner=NativePipelineRunner(pipeline_store(manager)),
        )
        assert first.status == StepStatus.SUCCEEDED
        assert first.metadata["alias"] == "<redacted>"
    with PipelineManager.resume(
        manager.config.delta_root,
        manager.config.staging_root,
        storage=manager.config.storage,
        preserve_staging=True,
    ) as resumed:
        runner = NativePipelineRunner(pipeline_store(resumed))
        cached = resumed.run(DurableCurator, step_runner=runner)
        assert cached.status == StepStatus.SUCCEEDED
        assert cached.disposition == StepDisposition.CACHE_HIT
        assert cached.metadata["alias"] == "<redacted>"
        assert not runner.packs
        assert cached.output_roles == first.output_roles == frozenset({"actual"})
    with _manager(tmp_path) as fresh:
        runner = NativePipelineRunner(pipeline_store(fresh))
        cached_again = fresh.run(DurableCurator, step_runner=runner)
        assert cached_again.disposition == StepDisposition.CACHE_HIT
        assert cached_again.metadata["alias"] == "<redacted>"
        assert not runner.packs
    with PipelineManager.resume(
        fresh.config.delta_root,
        fresh.config.staging_root,
        pipeline_run_id=fresh.config.pipeline_run_id,
        storage=fresh.config.storage,
    ) as reopened:
        assert reopened[-1].metadata["alias"] == "<redacted>"


def test_rejected_input_uri_remains_redacted_in_pending_and_failure(
    tmp_path: Path,
) -> None:
    with _manager(tmp_path) as manager:
        result = manager.run(
            IngestCSV,
            inputs=["https://:durable-uri-password@host.invalid/input.csv"],
            step_runner=NativePipelineRunner(pipeline_store(manager)),
        )
        assert result.status == StepStatus.FAILED
        assert "durable-uri-password" not in str(
            _rows(manager, TablePath.STEPS).to_dicts()
        )


@pytest.mark.parametrize("operation", [Transform, DurableCurator])
def test_secret_parameters_are_rejected_without_disclosure(
    operation: type[OperationDefinition],
) -> None:
    from artisan.composites.base.compiler import compile_definition
    from artisan.orchestration.engine.pipeline_submission import freeze_submission

    class Private(operation):
        name = "private_parameters_rejected"

        class Params(BaseModel):
            """Private fixture parameters.

            Attributes:
                credential: Typed secret which cannot enter a recipe.
            """

            credential: SecretStr

        params: Params

    for prepare in (partial(compile_definition, allow_curator=True), freeze_submission):
        with pytest.raises(ValueError) as error:
            prepare(Private, params={"credential": "private-scientific-value"})
        assert "private-scientific-value" not in str(error.value)
