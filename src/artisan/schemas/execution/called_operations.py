"""Provider-neutral prepared bindings for configuration-selected operation calls."""

from __future__ import annotations

import hashlib
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.composites.plan import CalledOperationContract
from artisan.schemas.execution.worker_transport import WorkerTransportHeader


class PreparedCalleePayload(BaseModel):
    """Controller-sealed opaque live payload for an isolated or remote callee worker."""

    model_config = ConfigDict(
        frozen=True,
        extra="forbid",
        ser_json_bytes="base64",
        val_json_bytes="base64",
    )

    header: WorkerTransportHeader
    payload: bytes = Field(min_length=1)

    @model_validator(mode="after")
    def _verify_payload_hash(self) -> Self:
        if hashlib.sha256(self.payload).hexdigest() != self.header.payload_sha256:
            msg = "Prepared callee payload differs from its transport header"
            raise ValueError(msg)
        return self


class InProcessCalledOperation(BaseModel):
    """Execute directly inside the parent Artisan worker process."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    route: Literal["in_process"] = "in_process"
    contract: CalledOperationContract


class IsolatedLocalCalledOperation(BaseModel):
    """Execute in a supervised child worker subprocess on the local host."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    route: Literal["isolated_local"] = "isolated_local"
    contract: CalledOperationContract
    callee_software_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    callee_payload: PreparedCalleePayload


class ExternalCalledOperation(BaseModel):
    """Marker for a callee dispatched by an external runner callback dispatcher."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    route: Literal["external"] = "external"
    contract: CalledOperationContract
    callee_software_digest: str = Field(pattern=r"^[0-9a-f]{64}$")


type PreparedCalledOperation = Annotated[
    InProcessCalledOperation | IsolatedLocalCalledOperation | ExternalCalledOperation,
    Field(discriminator="route"),
]
