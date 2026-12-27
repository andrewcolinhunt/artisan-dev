"""Exact occurrence and required-reference contracts independent of storage."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from copy import copy
from dataclasses import dataclass
from typing import Protocol, cast

from pydantic import BaseModel, ConfigDict, Field

from artisan.schemas.artifact.base import Artifact


class OccurrenceAddress(BaseModel):
    """Address one ordered artifact occurrence without merging equal content."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    invocation_id: str = Field(min_length=1, strict=True)
    role: str = Field(min_length=1, strict=True)
    index: int = Field(ge=0, strict=True)

    @property
    def key(self) -> str:
        """Return an unambiguous stable encoding of the address."""
        return json.dumps(
            [self.invocation_id, self.role, self.index], separators=(",", ":")
        )


class InputReference(OccurrenceAddress):
    """A consuming invocation's input position and expected artifact identity."""

    artifact_id: str = Field(pattern=r"^[0-9a-fA-F]{32}$", strict=True)

    @property
    def address(self) -> OccurrenceAddress:
        """Return the consuming input position, not its producer attribution."""
        return OccurrenceAddress(
            invocation_id=self.invocation_id, role=self.role, index=self.index
        )


@dataclass(frozen=True)
class ArtifactOccurrence:
    """One admitted address holding a finalized artifact."""

    address: OccurrenceAddress
    artifact: Artifact

    def __post_init__(self) -> None:
        if type(self.address) is not OccurrenceAddress:
            msg = "Producer occurrence requires an OccurrenceAddress, not an input reference"
            raise ValueError(msg)
        OccurrenceAddress.model_validate(self.address)
        if self.artifact.artifact_id is None:
            msg = "Occurrence artifacts must be finalized"
            raise ValueError(msg)
        self.artifact.finalize()


class RequiredReference(BaseModel):
    """An exact semantic referent with its expected content identity and type."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    address: OccurrenceAddress
    artifact_id: str = Field(pattern=r"^[0-9a-fA-F]{32}$", strict=True)
    artifact_type: str = Field(min_length=1, strict=True)


class OccurrenceArtifacts(Mapping[OccurrenceAddress, Artifact]):
    """Verified artifacts by occurrence, each read when it is looked up.

    Identities stay in memory, so finding an artifact by its ID reads no content.
    """

    def __init__(
        self,
        identities: Mapping[OccurrenceAddress, tuple[str, str]],
        read: Callable[[OccurrenceAddress], Artifact],
    ) -> None:
        """Pair each occurrence's artifact ID and type with a way to read it."""
        self._identities = dict(identities)
        self._read = read
        self._addresses: dict[str, list[OccurrenceAddress]] = {}
        for address, (artifact_id, _) in self._identities.items():
            self._addresses.setdefault(artifact_id, []).append(address)

    @classmethod
    def in_memory(
        cls, artifacts: Mapping[OccurrenceAddress, Artifact]
    ) -> OccurrenceArtifacts:
        """Verify and copy the membership of artifacts already in memory."""
        held = dict(artifacts)
        for address, artifact in held.items():
            ArtifactOccurrence(address, artifact)
        return cls(
            {
                address: (cast(str, artifact.artifact_id), artifact.artifact_type)
                for address, artifact in held.items()
            },
            held.__getitem__,
        )

    def __getitem__(self, address: OccurrenceAddress) -> Artifact:
        if address not in self._identities:
            raise KeyError(address)
        return self._read(address)

    def __contains__(self, address: object) -> bool:
        return address in self._identities

    def __iter__(self) -> Iterator[OccurrenceAddress]:
        return iter(self._identities)

    def __len__(self) -> int:
        return len(self._identities)

    def identity(self, address: OccurrenceAddress) -> tuple[str, str]:
        """Return an artifact's ID and type without reading its content."""
        return self._identities[address]

    def references(self, artifact_id: str) -> tuple[RequiredReference, ...]:
        """Name every occurrence of one artifact ID."""
        return tuple(
            RequiredReference(
                address=address,
                artifact_id=artifact_id,
                artifact_type=self._identities[address][1],
            )
            for address in self._addresses.get(artifact_id, ())
        )


@dataclass(frozen=True)
class ReferenceContext:
    """Admitted occurrences and validated direct parents available to a policy.

    Looking up an artifact may read its content again. Find a referent by ID with
    ``referent`` instead of comparing every artifact.
    """

    artifacts: Mapping[OccurrenceAddress, Artifact]
    direct_parents: tuple[OccurrenceAddress, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.artifacts, OccurrenceArtifacts):
            object.__setattr__(
                self, "artifacts", OccurrenceArtifacts.in_memory(self.artifacts)
            )
        self._bind_parents(self.direct_parents)

    def referent(self, artifact_id: str) -> RequiredReference | None:
        """Find the one occurrence of an artifact ID, preferring a direct parent.

        Returns:
            The occurrence, or None when the ID is absent or ambiguous.
        """
        matches = cast(OccurrenceArtifacts, self.artifacts).references(artifact_id)
        direct = tuple(item for item in matches if item.address in self.direct_parents)
        selected = direct or matches
        return selected[0] if len(selected) == 1 else None

    def with_direct_parents(
        self, direct_parents: Iterable[OccurrenceAddress]
    ) -> ReferenceContext:
        """Name other parents among artifacts that this context already verified."""
        context = copy(self)
        context._bind_parents(direct_parents)
        return context

    def _bind_parents(self, direct_parents: Iterable[OccurrenceAddress]) -> None:
        parents = tuple(direct_parents)
        if len(set(parents)) != len(parents) or any(
            parent not in self.artifacts for parent in parents
        ):
            msg = "Direct parents must be unique admitted occurrences"
            raise ValueError(msg)
        object.__setattr__(self, "direct_parents", parents)

    def validate(self, reference: RequiredReference) -> None:
        """Reject missing or incorrectly typed policy targets, reading no content."""
        if reference.address not in self.artifacts:
            msg = "Required referent is not an admitted occurrence"
            raise ValueError(msg)
        artifacts = cast(OccurrenceArtifacts, self.artifacts)
        if reference not in artifacts.references(reference.artifact_id):
            msg = "Required referent identity or type does not match"
            raise ValueError(msg)


class RequiredReferencePolicy(Protocol):
    """An artifact type's store-free semantic-reference resolver."""

    def __call__(
        self, artifact: Artifact, context: ReferenceContext
    ) -> Sequence[RequiredReference]:
        """Return exact required referents from artifact content or relationships."""
        ...
