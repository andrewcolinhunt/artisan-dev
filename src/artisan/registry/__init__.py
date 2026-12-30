"""Operation registry: discovery, schemas, summaries.

Public surface for introspecting available operations and composites.
"""

from __future__ import annotations

from artisan.registry.api import describe, examples, list_operations
from artisan.registry.discovery import (
    bootstrap_applications,
    bootstrapped_applications,
    discover,
)
from artisan.registry.models import (
    CompositeCallMetadata,
    CompositeStructureMetadata,
    DiscoveryError,
    DiscoveryReport,
    DiscoverySource,
    EphemeralOutputMetadata,
    InputSpecMetadata,
    NameCollision,
    OperationExample,
    OperationMetadata,
    OperationSummary,
    OutputSpecMetadata,
)
from artisan.registry.schemas import params_schema_for

__all__ = [
    "CompositeCallMetadata",
    "CompositeStructureMetadata",
    "DiscoveryError",
    "DiscoveryReport",
    "DiscoverySource",
    "EphemeralOutputMetadata",
    "InputSpecMetadata",
    "NameCollision",
    "OperationExample",
    "OperationMetadata",
    "OperationSummary",
    "OutputSpecMetadata",
    "bootstrap_applications",
    "bootstrapped_applications",
    "describe",
    "discover",
    "examples",
    "list_operations",
    "params_schema_for",
]
