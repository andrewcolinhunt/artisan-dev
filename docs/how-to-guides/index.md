# How-to Guides

Build operations, run them directly or in tracked pipelines, configure compute and storage, and work with results.

## Operations

- [Writing Creator Operations](writing-creator-operations.md) -- Build
  operations that produce new artifacts
- [Writing Curator Operations](writing-curator-operations.md) -- Build
  operations that filter, merge, or transform collections
- [Writing Composite Operations](writing-composite-operations.md) -- Group
  tightly coupled operations into reusable composites
- [Creating Artifact Types](creating-artifact-types.md) -- Define custom
  artifact types for your domain

## Running Operations and Pipelines

- [Call an Operation Without a Pipeline](writing-creator-operations.md#call-operation-directly) --
  Run creators or static composites directly in Python with `run_operation` or
  `Executor`
- [Select Calls Through Run Configuration](writing-creator-operations.md#select-calls-through-run-configuration) --
  Run data-dependent or adaptive creator calls under one outer step with
  `CalledOperation`
- [Building a Pipeline](building-a-pipeline.md) -- Create, wire, and execute
  a pipeline

## Configuration

- [Configuring Execution](configuring-execution.md) -- Resource allocation,
  batching, and runner configuration
- [Prepare Execute Environments](execute-environments.md) -- Declare and prepare
  command software with Pixi, Docker, or Apptainer
- [Use External Artifacts Without Copying Their Files](external-artifact-access.md) --
  Bind prepared weights or reference bundles and inspect explicit model defaults
- [Run Remote Workers](running-remote-workers.md) -- Prepare a provider worker
  and configure shared result storage
- [Prepare Tool Container Images](op-container-images.md) -- Build OCI or SIF
  tool images from a locked Pixi project
- [Configuring S3-Compatible Storage](configuring-s3.md) -- Point Delta
  Lake, staging, and inputs at S3, MinIO, or any S3-compatible backend

## Results

- [Inspect Evidence Locally](inspecting-evidence.md) -- Find available queries
  and inspect runs through Python or the CLI
- [Debug a Recorded Execution](debugging-executions.md) -- Replay one unit and
  retain diagnostic evidence
- [Export Complete Evidence](exporting-evidence.md) -- Save and verify complete
  assessments and comparisons
- [Export a Sanitized Inspection Store](exporting-publication-stores.md) -- Share
  scientific results with selected operational paths omitted
- [Connect an MCP Client](connecting-mcp.md) -- Discover operations and inspect
  runs and failure logs through the read-only MCP server
- [Inspecting Provenance](inspecting-provenance.md) -- Query lineage and trace
  artifact history
- [Exporting Results](exporting-results.md) -- Export accepted run outputs and materialize artifacts

## Cross-references

- [Concepts](../concepts/index.md) -- Understand the design decisions behind the tasks in these guides
- [Reference](../reference/index.md) -- Positioning, comparison to alternatives, public APIs, and terminology
- [Tutorials](../tutorials/index.md) -- Hands-on walkthroughs that introduce the framework interactively
