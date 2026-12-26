"""Ordinary variables leave runs alone, while real credentials stay protected."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from artisan.operations.curator import Filter
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.visualization import inspect_failures

from .conftest import get_execution_outputs

pytestmark = pytest.mark.integration

_FLAGS = {
    "TOKENIZERS_PARALLELISM": "false",
    "CLAUDE_CODE_SDK_HAS_HOST_AUTH_REFRESH": "1",
    "SMTP_AUTH": "required",
    "MAX_TOKENS": "8",
}


def _pipeline(root: Path) -> PipelineManager:
    return PipelineManager.create(
        name="environment_variables",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "working"),
        default_step_runner=LocalRunner(),
    )


def _first_pipeline(root: Path) -> list[list[str]]:
    """Run the pipeline that the README starts with and return its artifact IDs."""
    with _pipeline(root) as pipeline:
        generated = pipeline.run(DataGenerator, params={"count": 5, "seed": 42})
        assert generated.status is StepStatus.SUCCEEDED, generated.error
        transformed = pipeline.run(
            DataTransformer,
            inputs={"dataset": generated.output("datasets")},
            params={"scale_factor": 2.0, "noise_amplitude": 0.0},
        )
        assert transformed.status is StepStatus.SUCCEEDED, transformed.error
        scored = pipeline.run(
            MetricCalculator, inputs={"dataset": transformed.output("dataset")}
        )
        assert scored.status is StepStatus.SUCCEEDED, scored.error
        filtered = pipeline.run(
            Filter,
            inputs={"passthrough": transformed.output("dataset")},
            params={
                "criteria": [
                    {
                        "metric": "distribution.median",
                        "operator": "gt",
                        "value": 1.0,
                        "step_number": scored.step_number,
                    }
                ]
            },
        )
        assert filtered.status is StepStatus.SUCCEEDED, filtered.error
    return [
        sorted(get_execution_outputs(str(root / "delta"), step, role))
        for step, role in enumerate(("datasets", "dataset", "metrics", "passthrough"))
    ]


@pytest.fixture(scope="module")
def _expected_outputs(tmp_path_factory: pytest.TempPathFactory) -> list[list[str]]:
    with pytest.MonkeyPatch.context() as patch:
        for name in _FLAGS:
            patch.delenv(name, raising=False)
        return _first_pipeline(tmp_path_factory.mktemp("expected"))


@pytest.mark.parametrize(("name", "value"), _FLAGS.items())
def test_first_pipeline_ignores_ordinary_variables(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    _expected_outputs: list[list[str]],
    name: str,
    value: str,
) -> None:
    monkeypatch.setenv(name, value)
    assert _first_pipeline(tmp_path) == _expected_outputs


def test_operation_reads_a_credential_that_records_never_show(tmp_path: Path) -> None:
    """A plain LocalRunner passes the variable on; only its value is redacted."""
    environment = tmp_path / "environment"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "venv",
            "--without-pip",
            "--system-site-packages",
            str(environment),
        ],
        check=True,
    )
    (site,) = (environment / "lib").glob("python*/site-packages")
    (site / "variable_application.py").write_text(
        dedent("""
            import os
            from artisan.operations.examples import DataGenerator

            class ReadsVariable(DataGenerator):
                name = "reads_variable"

                def execute_function(self, inputs):
                    token = os.environ["EXAMPLE_API_TOKEN"]
                    raise RuntimeError(
                        f"parallel=false part 1 of 10 in /tmp/run1/part-01.csv: {token}"
                    )
        """)
    )
    metadata = site / "variable_application-1.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text("Name: variable_application\nVersion: 1.0\n")
    (metadata / "RECORD").write_text("variable_application.py,,\n")
    token = "synthetic-private-token-0001"
    subprocess.run(
        [
            str(environment / "bin/python"),
            "-c",
            dedent("""
                import sys
                from pathlib import Path
                from artisan.orchestration import PipelineManager, StepStatus
                from artisan.orchestration.runners import LocalRunner
                from variable_application import ReadsVariable

                root = Path(sys.argv[1])
                with PipelineManager.create(
                    "variables",
                    str(root / "delta"),
                    str(root / "staging"),
                    working_root=str(root / "working"),
                    default_step_runner=LocalRunner(),
                ) as pipeline:
                    assert pipeline.run(ReadsVariable).status is StepStatus.FAILED
            """),
            str(tmp_path),
        ],
        check=True,
        env={**os.environ, **_FLAGS, "EXAMPLE_API_TOKEN": token},
        timeout=120,
    )
    (failure,) = inspect_failures(str(tmp_path / "delta")).to_dicts()
    log = (tmp_path / "logs" / "failures" / failure["log"]).read_text()
    for text in (failure["error"], log):
        assert (
            "parallel=false part 1 of 10 in /tmp/run1/part-01.csv: <redacted>" in text
        )
        assert token not in text
