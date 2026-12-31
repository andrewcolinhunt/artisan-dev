# Positioning and Design Approach

Artisan is a Python framework for building computational methods and result
records that compound across runs, team members, and coding agents.

Teams use Artisan as the execution, contract, and provenance layer underneath
domain packages, notebooks, and agent harnesses. It provides a Python library,
a CLI, and a Delta Lake storage model. It is not a hosted web application, a
live orchestration dashboard, or a multi-user collaboration service.

---

## Separating tool execution from pipeline tracking

Workflow managers such as Nextflow, Snakemake, Airflow, and Prefect center on
scheduling a DAG of batch jobs or file-producing rules. A task definition
usually belongs to the workflow engine and assumes its scheduling and storage
lifecycle.

Artisan centers on typed domain data and checked tool integrations, and it
separates running an integration from committing a pipeline step. One
integration works at three levels of overhead:

| Level | How it runs | When to use it |
| --- | --- | --- |
| Direct execution in Python | Runs native Python in-process or launches a managed tool subprocess, returning finalized outputs and validated lineage in memory (`run_operation`, `Executor`) | Unit tests, notebooks, and fast exploratory or agent loops that do not need store commits |
| Bounded composition | Runs a static sequence of tools (`CompositeDefinition`) or a data-dependent loop (`CalledOperation`) under one outer cache and publication boundary while discarding temporary intermediates; static composites and worker-compatible callees share one worker, while foreign-environment `CalledOperation` callees run in isolated local child workers or remote Modal `CallbackWorker` deployments | Reusable multi-step methods or adaptive searches where only the final outputs belong in storage |
| Tracked pipelines | Adds admission, two-level caching, batching, staged atomic commits to Delta Lake, crash recovery, replay, and remote workers (`PipelineManager`) | Campaigns that need durable history, cross-run reuse, crash recovery, or scaling across local, Modal, or Slurm compute |

This split keeps teams from maintaining two parallel wrappers for the same
tool, one quick script for exploration and a second integration for batch
pipelines. Fast, unpersisted work stays outside the storage and commit
machinery. Persistence and provenance apply at the boundary where results are
worth keeping, caching, or scaling.

See [Operations Model](../concepts/operations-model.md) and
[Composites and Composition](../concepts/composites-and-composition.md) for the
execution lifecycle behind these boundaries.

---

## Explicit contracts that compound

Computational research tends to lose momentum in two places: tools get
re-wrapped for every new study, and past results cannot be reused because no
one can verify which inputs, settings, or software produced them.

Artisan addresses both through explicit contracts:

- **Shared domain definitions:** A domain package defines the data types and
  tool integrations a field works with. Each integration declares its accepted
  inputs, parameters, outputs, parent-child derivation rules, and (for
  external tools) a locked Pixi environment. Artisan validates those contracts
  when modules are imported, and tests stay with the integration.
- **Exact per-result lineage:** When an integration processes a batch of
  inputs, it declares which specific inputs produced each output. Later steps
  can trace downstream measurements back to earlier candidates without relying
  on directory conventions or filename parsing.
- **Cross-run reuse:** Persisted runs write accepted results to a queryable
  Delta Lake store. Identical artifacts deduplicate by content while exact
  output occurrences stay intact. Later runs against the same store can load
  earlier steps, apply new evaluations to stored intermediates, and reuse
  cached work when qualified software, inputs, and settings match.

Once those contracts are declared, Artisan handles input materialization,
isolated tool environments, batching and worker packing, qualified caching,
staged commits, crash recovery, cancellation, and replay.

---

## Skills and checked software

Artisan divides responsibilities across three layers:

| Layer | Responsibility |
| --- | --- |
| Artisan core | Run declared computations, prepare tool environments, check contracts, and record accepted results and lineage |
| Domain packages | Define field-specific data schemas, validation rules, and reusable tool integrations |
| Humans and coding agents | Choose objectives, interpret evidence, author new integrations, and decide what to try next |

Agent skills and checked software do different jobs. A skill holds evolving
research strategy, heuristics, and instructions for when to depart from a
standard procedure. Checked software enforces the agreements participants rely
on: valid schemas, typed parameters, exact lineage, locked tool environments,
and a clear boundary between completed commits and interrupted attempts.

This separation shapes how coding agents work with Artisan. Without explicit
contracts, coding agents tend to write one-off scripts and reinvent file
parsers for every session. Artisan asks for stricter upfront declarations than
an ad-hoc script. That structure is deliberate: import-time validation catches
contract errors early, and coding agents using Artisan's portable skills can
author and test reusable data types, tool integrations, and pipelines instead
of disposable glue code.

For persisted runs, the `artisan` CLI (`runs`, `status`, `failures`, `reuse`,
`provenance`, `op`, and `skills` with `--json`) and direct Python/Polars readers
(`artisan.visualization`, `artisan.orchestration`, and `artisan.provenance`)
expose run status, failures, accepted outputs, exact unrounded metrics, and
lineage without scraping logs or reconstructing directory layouts. These
interfaces keep execution status, accepted membership, and scientific analysis
separate. See
[Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md).

---

## What holds up as frontier models improve

General models are taking over work that used to require chains of specialized
tools. In computational protein design, for example, an agent editing
sequences directly against fast structural feedback can outperform fixed
pipelines of specialist generative tools.

Artisan's value does not depend on preserving fixed generator pipelines. Even
when a single model proposes candidates directly inside an adaptive loop,
computational work still relies on:

- **Checked domain representations** so tools and analyses agree on what a
  candidate, measurement, or configuration contains.
- **Verified external evaluators and oracles** (such as structure prediction,
  simulation, biophysical checks, or assay ingestion) running in reproducible
  software environments.
- **A queryable record across campaigns** so teams and agents can avoid
  recomputing expensive evaluations, test new criteria on historical
  candidates, and continue work started in an earlier run.

Because Artisan separates tool execution from pipeline persistence, an
adaptive agent loop does not have to commit a pipeline step on every turn. It
can call Artisan evaluators directly from Python or run a bounded search under
one outer step, then store and scale the results worth keeping.

---

## Threat Model and Non-Goals

Artisan assumes a trusted user and a capable coding agent running on their own
workstation, HPC allocation, or cloud account. Framework complexity stays
proportional to real scientific and operational failures:

- **Guard against real failures, not tampering:** Defend against accidental
  scientific bugs (contract mismatches, misaligned batches, scrambled lineage,
  stale cache reuse), process crashes, out-of-memory kills, orphaned child or
  GPU processes, and accidental credential leaks in persisted records. Artisan
  does not attempt tamper-proofing or zero-trust defenses against hostile local
  disks, mutating host binaries, or adversarial prompt-injection bots.
- **Standard tooling over bespoke infrastructure:** Use Pixi, PEP 517
  packaging, Docker, Apptainer, Modal, Delta Lake, and Polars through their
  documented public interfaces rather than custom binary wrappers or private
  SDK internals.
- **Design for capable coding agents:** Coding agents using Artisan have
  Python, Polars, and shell access. Artisan provides direct Python and Polars
  readers, an ergonomic CLI (`--json`), clear Python and Pydantic exceptions,
  and concise Markdown skills rather than fixed RPC envelopes, custom
  byte-budget pagination, error-stripping boundaries, or bespoke analysis DSLs.

---

## When a simpler harness fits better, and current limits

Artisan is not the right fit for every task. A plain Python script or a small
custom harness is faster to set up for a one-off experiment, a single short
adaptive loop against an in-memory model, or work that does not need durable
provenance or cross-run reuse. See
[Comparison to Alternatives](comparison-to-alternatives.md) for how Artisan
compares to workflow managers.

Account for these current boundaries when deciding where Artisan fits:

- **Upfront authoring effort:** Writing a new artifact type or tool
  integration by hand takes more boilerplate than writing a plain function.
  The return appears when methods are reused across studies, scaled across
  workers, or authored with coding agents against Artisan's skills.
- **Single-writer storage:** Only one process can write to a Delta store at a
  time, and Artisan refuses a second one. Today, teams collaborate by
  sharing versioned domain packages and by sharing read-only evidence through
  sanitized
  [publication exports](../how-to-guides/exporting-publication-stores.md), not
  by running concurrent writers against one live store.
- **Fixed store schemas:** Stores enforce exact schemas. Adding a new artifact
  type or changing an existing type's schema requires a fresh store rather
  than an in-place migration.
- **Subprocess startup for isolated tools:** Native Python operations run in
  the calling process, so in-process models can stay loaded across direct
  calls. Operations that run external commands or isolated tool environments
  start a subprocess per invocation; Artisan does not manage a persistent
  model server across separate calls.
- **Outer-boundary caching in nested loops:** Inner tool calls run inside a
  single parent step do not have independent caches or recovery checkpoints.
  Caching and recovery apply to the outer step.
- **Execution facts versus scientific rationale:** Artisan records inputs,
  parameters, software, outputs, and declared parents. It does not establish
  that a method is scientifically valid, and it does not automatically capture
  why a researcher chose a hypothesis or threshold; authored notes and
  interpretations stay outside the execution record.
- **Read-only inspection:** The CLI and Python inspection readers query
  recorded evidence without scheduling or modifying pipeline runs.
