# Comparison to Alternatives

Choose Artisan when Python computational work needs reusable tool integrations,
typed artifacts, explicit per-artifact lineage, and queryable results. Unlike
workflow engines whose task definitions assume a scheduler or workflow run,
Artisan decouples tool execution from pipeline persistence: the same
`OperationDefinition` or `CompositeDefinition` can run directly in Python
(`run_operation`, `Executor`), inside a bounded composition or adaptive loop
(`CalledOperation`), or as a tracked step under `PipelineManager`. Artisan runs
locally without an orchestration server, and cluster execution uses a separate
runner provider to prepare and place the entire Artisan worker.

A plain Python script or a small custom harness is faster to set up for a
one-off experiment, a short in-memory loop, or work that does not need durable
provenance or cross-run reuse. See
[Positioning and Design Approach](positioning.md) for the full design tradeoffs
and current limits.

Use the linked framework documentation to check behavior for the version you
plan to use.

## Choosing a framework

| Computational need | Tool or framework to evaluate |
| --- | --- |
| Run a one-off script or short in-memory loop without durable provenance | Plain Python script or small custom harness |
| Connect command-line processes through data channels and resume prior tasks | [Nextflow](https://docs.seqera.io/nextflow/cache-and-resume) |
| Describe file-producing rules and their dependencies in a Python-based workflow language | [Snakemake](https://snakemake.readthedocs.io/en/stable/) |
| Schedule and monitor task DAGs through a scheduler and metadata database | [Airflow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) |
| Add run tracking, retries, deployments, and schedules to Python functions | [Prefect](https://docs.prefect.io/v3/concepts/flows) |
| Reuse typed tool integrations directly in Python or in tracked pipelines with queryable provenance | Artisan |

An external scheduler can launch an Artisan script. Artisan then owns that
script's step execution, result storage, and provenance. It does not provide a
scheduling service or a live orchestration dashboard.

## Caching and result storage

- **Nextflow** resumes tasks with `-resume` when their task hashes match and the
  required outputs remain in the work directory. Its default file hash uses
  path, size, and modification time; other cache modes change this behavior.
  See [caching and resuming](https://docs.seqera.io/nextflow/cache-and-resume).
- **Snakemake** offers an opt-in cache shared across workflows. It hashes the
  steps, parameters, inputs, and software environment that determine an output.
  See [between-workflow caching](https://snakemake.readthedocs.io/en/stable/executing/caching.html).
- **Prefect** provides configurable task cache policies and result persistence.
  Reusing persisted results requires a matching cache key and accessible result
  storage. See [caching](https://docs.prefect.io/v3/concepts/caching).
- **Artisan** hashes prepared operation configuration and ordered input
  occurrences, then reuses eligible committed results. `CachePolicy` controls
  which terminal outcomes qualify. Operations that read changing external
  state can opt out of reuse. See
  [cache configuration](../how-to-guides/configuring-execution.md#set-cache-policy).

Artisan stores embedded artifact payloads, metadata, execution records, and
provenance in Delta Lake tables. Externally backed artifacts retain verified
file locations. Each table transaction is atomic; Artisan's completion records
control visibility across related tables. Raw Delta queries bypass that
cross-table boundary. See [storage](../concepts/storage-and-delta-lake.md).

## Mapping concepts

These are approximate correspondences, not interchangeable APIs. In Artisan,
`OperationDefinition` and `CompositeDefinition` are not bound to
`PipelineManager`: you can run creators and static composites directly in Python
with `run_operation` or `Executor`, or use `CalledOperation` to run configured
inner creator or static `CompositeDefinition` calls (with optional
`runner_resources` overrides for isolated or remote callees) inside one parent
step for bounded adaptive loops.

| Other framework concept | Artisan interface |
| --- | --- |
| Nextflow process, Snakemake rule, Airflow task, Prefect task | `OperationDefinition`, with declared input and output roles (callable directly in Python or in a pipeline) |
| Nextflow workflow, Snakefile, Airflow DAG, Prefect flow | `PipelineManager`, which submits and records pipeline steps |
| Dependency between tasks or rules | `OutputReference`, connecting a step's output role to a later input |
| Reusable group of transformations | `CompositeDefinition` for static wiring (callable directly or as one step), or `CalledOperation` for configured inner creator or static composite calls in a bounded adaptive loop under one parent step's persistence and cache boundary |
| Produced file or task return value | An artifact with a type, content identity, and declared parents |

An operation may produce many artifacts within one execution. It declares the
parents of each output, allowing provenance queries within a batch. Artisan
validates and records those declarations; it does not infer scientific lineage
from filenames or command arguments.

(comparison-prefect-relationship)=
## Artisan's native orchestration boundary

Artisan is independent of Prefect. `PipelineManager` owns step sequencing,
input resolution, cache lookup, and persistence. Its local runner uses worker
processes. Artisan also includes a Modal runner, available with the `modal`
extra. External runners use the contracts in `artisan.orchestration.runner_api`.

The separate `artisan-submitit` package submits one SLURM job per worker pack,
or one step inside an existing allocation. Users pass configured runner instances
to Artisan.
The selected runner places the worker lifecycle. Command operations declare
their tool software independently through a locked Pixi project.

See [configuring execution](../how-to-guides/configuring-execution.md) for
placement choices and [runner providers](../contributing/coding-conventions.md#external-step-runner-providers)
for the integration contract.
