"""Tiny installed application used only by fresh-interpreter registration tests."""

from __future__ import annotations

from enum import StrEnum, auto
from typing import Any, ClassVar

from pydantic import Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.examples import DataGenerator
from artisan.schemas import (
    ArtifactResult,
    ArtifactTypeDef,
    CSVArtifact,
    ExecuteInput,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
)


class ApplicationNote(CSVArtifact):
    """A CSV payload with an application-owned artifact type."""

    artifact_type: str = Field(default="application_note", frozen=True)


class ApplicationNoteType(ArtifactTypeDef):
    key = "application_note"
    table_path = "artifacts/application_notes"
    model = ApplicationNote
    required_references = None


class ApplicationNoteGenerator(DataGenerator):
    """Generate test application artifacts through the native creator lifecycle."""

    name = "application_note_generator"
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "datasets": OutputSpec(
            artifact_type="application_note", derives_from={"inputs": []}
        ),
    }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = super().postprocess(inputs)
        result.artifacts = {
            role: [
                ApplicationNote.model_validate(
                    item.model_dump(exclude={"artifact_type"})
                )
                for item in artifacts
            ]
            for role, artifacts in result.artifacts.items()
        }
        return result


class ApplicationReportGenerator(ApplicationNoteGenerator):
    """Produce application notes and framework CSV files in the same unit."""

    name = "application_report_generator"

    class OutputRole(StrEnum):
        datasets = auto()
        notes = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        **DataGenerator.outputs,
        "notes": OutputSpec(
            artifact_type="application_note", derives_from={"inputs": []}
        ),
    }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        datasets = DataGenerator.postprocess(self, inputs)
        notes = super().postprocess(inputs)
        datasets.artifacts["notes"] = notes.artifacts["datasets"]
        datasets.lineage = {"datasets": [], "notes": []}
        return datasets


class ApplicationNoteWriter(OperationDefinition):
    """Derive one application note from each CSV file."""

    name = "application_note_writer"

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        notes = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        "dataset": InputSpec(artifact_type="csv", materialize=False)
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "notes": OutputSpec(
            artifact_type="application_note", derives_from={"inputs": ["dataset"]}
        ),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> None:
        """The note is written from the input content alone."""

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult(artifacts={"notes": []}, lineage={"notes": []})
        for index, dataset in enumerate(inputs.input_artifacts["dataset"]):
            note = ApplicationNote.draft(
                content=f"note\n{dataset.artifact_id}\n".encode(),
                original_name=f"note-{index}.csv",
                step_number=inputs.step_number,
            )
            result.add_artifact(
                "notes",
                note,
                sources={"dataset": [inputs.ref("dataset", index=index)]},
            )
        return result


class ApplicationNoteCounter(OperationDefinition):
    """Count the notes that are associated with each CSV file."""

    name = "application_note_counter"

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        counts = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        "dataset": InputSpec(
            artifact_type="csv",
            materialize=False,
            with_associated=("application_note",),
        )
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "counts": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["dataset"]}
        ),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> None:
        """The count needs only the captured associations."""

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult(artifacts={"counts": []}, lineage={"counts": []})
        for index, dataset in enumerate(inputs.input_artifacts["dataset"]):
            notes = inputs.associated_artifacts(dataset, "application_note")
            result.add_artifact(
                "counts",
                MetricArtifact.draft(
                    content={"notes": len(notes)},
                    original_name=f"count-{index}.json",
                    step_number=inputs.step_number,
                ),
                sources={"dataset": [inputs.ref("dataset", index=index)]},
            )
        return result
