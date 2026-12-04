# Concepts

Start with [Design Principles](design-principles.md) to see how teams share
methods and use the history of individual results in later analyses.
For an overview of how the framework runs operations and stores results, see
[Architecture Overview](architecture-overview.md).

## System architecture

- [Architecture Overview](architecture-overview.md) -- High-level system
  structure and component relationships
- [Operations Model](operations-model.md) -- Why Creators and Curators, the
  three-phase execution model, and the spec system
- [Composites and Composition](composites-and-composition.md) -- Reusable
  creator compositions with one outer persistence and cache boundary
- [Artifacts and Content Addressing](artifacts-and-content-addressing.md) --
  Immutable artifacts and hash-based identity
- [Pipeline Configuration](pipeline-configuration.md) -- Orchestrator-level
  settings captured by PipelineConfig

## Data and tracking

- [Provenance System](provenance-system.md) -- Dual provenance: execution
  and artifact lineage tracking
- [Execution Flow](execution-flow.md) -- Dispatch, execute, commit lifecycle
- [Error Handling](error-handling.md) -- Failure policies, diagnostics, and
  output availability
- [Storage and Delta Lake](storage-and-delta-lake.md) -- Why Delta Lake for
  artifact persistence

## Cross-references

- [Positioning and Design Approach](../reference/positioning.md) -- Design tradeoffs, execution levels, coding-agent workflows, and current boundaries
- [Tutorials](../tutorials/index.md) -- Hands-on walkthroughs that demonstrate these concepts in practice
- [How-to Guides](../how-to-guides/index.md) -- Task-oriented instructions that apply these concepts
- [Python API](../reference/python-api.md) -- Public entry points and links to source definitions and docstrings
