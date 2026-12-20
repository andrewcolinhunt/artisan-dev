"""Agent-facing operation registry: discovery, schemas, summaries.

Public surface for the MCP server (``artisan_list_operations``,
``artisan_describe_operation``, ``artisan_examples``) and for Python-side
callers introspecting available operations.
"""

from __future__ import annotations

from artisan.registry.api import describe, examples, list_operations
from artisan.registry.capabilities import CapabilitiesPayload, capabilities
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
from artisan.registry.retention import (
    CallbackOutputSpec,
    DiagnosticsRetention,
    EphemeralCallbackRetention,
    EphemeralCompositeOutputRetention,
    PersistedOutputRetention,
    RetentionSummary,
    describe_retention,
)
from artisan.registry.schemas import params_schema_for

__all__ = [
    "CallbackOutputSpec",
    "CapabilitiesPayload",
    "CompositeCallMetadata",
    "CompositeStructureMetadata",
    "DiagnosticsRetention",
    "DiscoveryError",
    "DiscoveryReport",
    "DiscoverySource",
    "EphemeralCallbackRetention",
    "EphemeralCompositeOutputRetention",
    "EphemeralOutputMetadata",
    "InputSpecMetadata",
    "NameCollision",
    "OperationExample",
    "OperationMetadata",
    "OperationSummary",
    "OutputSpecMetadata",
    "PersistedOutputRetention",
    "RetentionSummary",
    "bootstrap_applications",
    "bootstrapped_applications",
    "capabilities",
    "describe",
    "describe_retention",
    "discover",
    "examples",
    "list_operations",
    "params_schema_for",
]
