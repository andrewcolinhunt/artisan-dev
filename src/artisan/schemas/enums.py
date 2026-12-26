"""Framework-wide enumeration types.

Defines enums for cache policy, failure handling, grouping
strategies, and Delta Lake table paths.
"""

from __future__ import annotations

from enum import Enum


class FailurePolicy(Enum):
    """Policy for handling failures during step execution.

    - CONTINUE: Log failures and continue processing remaining items.
      Commit successful items and report failures in StepResult.
    - FAIL_FAST: Stop after the first observed failure. Persist the failed
      attempt and any already-finished sibling work before returning failure.
    """

    CONTINUE = "continue"
    FAIL_FAST = "fail_fast"


class CachePolicy(Enum):
    """Policy controlling which usable terminal step can be a cache hit.

    - ALL_SUCCEEDED: Cache hit only for ``succeeded`` attempts.
    - STEP_COMPLETED: Cache hit for ``succeeded`` or ``partial`` attempts.
      Failed, cancelled, and skipped attempts never qualify.
    """

    ALL_SUCCEEDED = "all_succeeded"
    STEP_COMPLETED = "step_completed"


class GroupByStrategy(Enum):
    """Strategy for pairing multi-input artifact streams.

    Set via ``OperationDefinition.group_by`` to control how artifacts
    from different input roles are matched before dispatch.

    - LINEAGE: Pairs an artifact with its nearest ancestor in the other role.
      Fails when nothing matches.
    - CROSS_PRODUCT: Pairs every combination.
    - ZIP: Pairs by position. A pipeline step fails when recorded ancestry shows
      that an artifact belongs with another partner.
    - NAME: Pairs artifacts with the same ``original_name`` stem. Fails when
      nothing matches.
    """

    LINEAGE = "lineage"
    CROSS_PRODUCT = "cross_product"
    ZIP = "zip"
    NAME = "name"


class TablePath(str, Enum):
    """Delta Lake table paths relative to delta_root (framework tables only).

    Artifact content tables (data, metrics, configs, file_refs) are now
    managed by ArtifactTypeDef in the artifact type registry.

    Since TablePath is (str, Enum), members ARE their string value and
    work directly in path construction without .value.
    """

    ARTIFACT_INDEX = "artifacts/index"
    ARTIFACT_LOCATIONS = "artifacts/locations"

    ARTIFACT_EDGES = "provenance/artifact_edges"
    EXECUTION_EDGES = "provenance/execution_edges"

    EXECUTIONS = "orchestration/executions"
    CACHE_REUSE = "orchestration/cache_reuse"
    LOGICAL_COMMITS = "orchestration/logical_commits"
    STEPS = "orchestration/steps"

    @property
    def table_name(self) -> str:
        """Short table name (last path segment), used for staging filenames."""
        return self.value.rsplit("/", 1)[-1]
