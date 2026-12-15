"""Closed bytes-only exchange into one qualified SDK-owned worker invocation."""

from __future__ import annotations

from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from artisan.modal.bindings import ModalFunctionProfile, ModalRuntimePayload
from artisan.modal.gpu import capture_worker_gpu
from artisan.modal.runtime import verify_modal_function, verify_modal_runtime
from artisan.modal.worker import verify_worker_activation
from artisan.orchestration.runner_api import (
    InertCallControl,
    InertCallResult,
    InertWorkerCall,
    WorkerTransportHeader,
    execute_inert_call,
    verify_runtime_compatibility,
)

WORKING_ROOT = Path("/tmp/artisan-modal-calls")


class ModalCall(BaseModel):
    """Inert provider preflight plus the exact shared live-call envelope."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, ser_json_bytes="base64", val_json_bytes="base64"
    )

    domain: Literal["artisan.modal-call"] = "artisan.modal-call"
    schema_version: Literal[1] = 1
    function: ModalFunctionProfile
    runtime: ModalRuntimePayload
    header: WorkerTransportHeader
    payload: bytes = Field(min_length=1)
    reply_context: bytes = Field(min_length=1)
    preserve_working: bool = Field(default=False, strict=True)

    @field_validator("schema_version", mode="before")
    @classmethod
    def _version(cls, value: object) -> object:
        if type(value) is not int:
            message = "Modal call schema version must be an integer"
            raise ValueError(message)
        return value

    @model_validator(mode="after")
    def _exact_call(self) -> Self:
        self.inert()
        return self

    def inert(self) -> InertWorkerCall:
        """Validate exact reply domain and payload hash before any live decoding."""
        return InertWorkerCall(self.header, self.payload, self.reply_context)


def execute_call(request: ModalCall, control: InertCallControl) -> InertCallResult:
    """Verify actual activation/platform and GPU hardware before live unpickling."""
    request.inert()
    verify_worker_activation()
    verify_modal_runtime(request.runtime)
    verify_modal_function(request.function)
    if request.function.gpu_count > 0:
        verify_runtime_compatibility(request.header.compatibility)
        capture_worker_gpu(
            request.function.gpu_count,
            expected_gpu_type=request.function.gpu_type,
        )
    return execute_inert_call(
        request.inert(),
        working_root=WORKING_ROOT,
        preserve_working=request.preserve_working,
        control=control,
    )
