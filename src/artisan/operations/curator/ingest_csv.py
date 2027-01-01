"""Ingest files as CSVArtifacts.

Concrete IngestFiles subclass that reads file content from disk and
produces CSVArtifact drafts.
"""

from __future__ import annotations

from enum import StrEnum, auto
from typing import TYPE_CHECKING, ClassVar

from artisan.operations.curator.ingest_files import IngestFiles
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem


class IngestCSV(IngestFiles):
    """Emit one CSV draft at a time within a single all-or-nothing execution.

    Raw file paths passed directly to ``pipeline.run(IngestCSV,
    inputs=["/path/to/file.csv", ...])`` are automatically registered as
    ``file_ref`` artifacts before ingestion.
    """

    name = "ingest_csv"
    version = "2"
    description = "Import files into the provenance graph as CSV artifacts"

    inputs: ClassVar[dict[str, InputSpec]] = {
        IngestFiles.InputRole.file: InputSpec(
            artifact_type=ArtifactTypes.FILE_REF,
            required=True,
            description=(
                "File refs to ingest. Passing raw file paths directly, such as "
                'pipeline.run(IngestCSV, inputs=["/path/to/file.csv", ...]), '
                "automatically registers them as file_ref artifacts."
            ),
        ),
    }

    class OutputRole(StrEnum):
        csv = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.csv: OutputSpec(
            artifact_type="csv",
            description="Ingested CSV artifact",
            derives_from={"inputs": ["file"]},
        ),
    }

    runner_resources: RunnerResources = RunnerResources(
        cpus=1, memory_gb=4, gpus=0, time_limit="00:10:00"
    )

    batch_strategy: BatchStrategy = BatchStrategy(
        artifacts_per_unit=1, units_per_worker=1, job_name="ingest"
    )

    def convert_file(
        self,
        file_ref: FileRefArtifact,
        step_number: int,
        *,
        fs: AbstractFileSystem | None = None,
    ) -> CSVArtifact:
        """Convert a FileRefArtifact into a draft CSVArtifact.

        Args:
            file_ref: The file reference to convert.
            step_number: Current pipeline step number.
            fs: Configured filesystem for reading the file.

        Returns:
            A draft CSVArtifact with content read from disk.
        """

        content = file_ref.read_content(fs=fs)
        filename = f"{file_ref.original_name}{file_ref.extension or ''}"

        return CSVArtifact.draft(
            content=content,
            original_name=filename,
            step_number=step_number,
            external_path=file_ref.path,
        )
