# Provenance System

Artisan records which executions consumed and produced artifacts, and which
exact parents an operation declared for each new output. These records support
execution inspection, artifact lineage queries, and later computations over the
recorded relationships.

For example, a pipeline transforms a dataset and then measures the transformed
output. A later operation can use [lineage pairing](operations-model.md#pairing-strategies)
to match that measurement with the original dataset. A
[filter](../how-to-guides/building-a-pipeline.md#filtering-by-metrics) can use
downstream measurements to select which datasets continue through the pipeline.

## Two complementary systems

**Execution provenance** records an operation's configuration and the artifacts
it consumed and produced. **Artifact provenance** records each output's exact
parents.

## Why both systems are necessary

An operation processes a batch of artifacts. A single execution record shows
"consumed {A, B, C}, produced {D, E, F}" -- but not which input produced which
output. The correspondence A->D, B->E, C->F is invisible from the execution
record alone.

```
Execution provenance              Artifact provenance

Executions row                    A ──→ D
  consumed: [A, B, C]            B ──→ E
  produced: [D, E, F]            C ──→ F

      ↑                               ↑
"What went in and out"          "Which produced which"
```

The operation must retain each output's parent association while computing
and return it explicitly. Reconstructing it later from filenames or grouping
positions can record the wrong relationship.

After postprocess, Artisan validates the
declarations, resolves exact output references, and stages the resulting edges
alongside artifacts. Both become visible through the same completed logical
commit. There is no separate lineage reconstruction step.

---

## Dual identity for executions

Computation identity is separate from the identity of an attempt:

| Identity | Purpose | Computed from |
|----------|---------|---------------|
| Cache identity | Eligible computation reuse | Compiled recipe, resolved software, exact input semantics, and frozen dependencies |
| Attempt and delivery identities | Ownership and provenance | Fresh IDs for the admitted unit and its worker delivery |

Matching computation identity permits lookup; reuse still requires qualified
software and a verified accepted result. Re-executing the same computation
creates fresh ownership. Reusing it preserves the original accepted producer.

---

## How lineage is captured

Operations declare which artifacts produced each output. Artisan checks these
declarations and records them while the execution context is available.
It does not choose parents from filenames, input order, dispatch groups, or
config contents. Execution participation is still recorded automatically.

For example, an operation transforms dataset X and computes a metric from the
transformed output. It declares `X -> transformed -> metric`. An additional
reference dataset used during execution appears in execution provenance and
cache identity, but becomes an artifact parent only if the operation declares it.

## Explicit lineage

Every successful `ArtifactResult` contains matching role keys in `artifacts` and
`lineage`. Each derived output occurrence has mappings to all its required
parent roles. Root roles explicitly contain an empty mapping list. The rule is
the same for creators and artifact-producing curators.

The result addresses outputs by their exact index within a role's list.
A `LineageMapping` supplies a target `draft_index`, a `source_role`, and either
an exact input reference, an unambiguous input `source_artifact_id`, or a sibling
`source_output_index`. An input reference includes its role-local index, expected
ID, and owner so repeated equal-content inputs remain distinguishable. Duplicate
human names are legal; names never resolve a declaration. List positions must
remain stable until finalization.

Authors can build these records manually or use the optional
`ArtifactResult.add_artifact` method. The method appends a draft and its supplied
parents together and returns its index. It chooses no parents. Both forms receive
the same validation. See the [creator authoring guide](../how-to-guides/writing-creator-operations.md#creator-explicit-lineage)
for examples.

## Lineage declaration

The [`derives_from`](operations-model.md#output-specs) field on `OutputSpec`
constrains the mappings supplied for each output occurrence. With no
`optional_parent_roles`, every listed role is required:

| Pattern | Required declaration |
| --- | --- |
| `{"inputs": ["data"]}` | At least one parent from input role `data`, and no other roles |
| `{"inputs": ["left", "right"]}` | At least one input parent from each role; multiple parents within a role are allowed |
| `{"outputs": ["processed"]}` | At least one co-produced output addressed by its index in `processed` |
| `{"inputs": ["reference"], "outputs": ["processed"]}` | At least one input reference and one co-produced output, both required for each occurrence |
| `{"inputs": []}` | A root role, with an explicit empty lineage list |

Use `optional_parent_roles` to permit a declared parent role to be absent from
an individual result. This tuple contains role names. Listing a name declared
in both input and output namespaces makes it optional in both. Every supplied
parent still needs a valid reference in its declared namespace.

Every creator output needs a contract. `None` is permitted only for passthrough
outputs; curators that emit drafts need contracts too. A curator with no static
outputs may emit runtime-named root roles with explicit empty lineage lists.
Input and output namespaces remain distinct even when they use the same role
name. Empty dictionaries and output-role cycles are rejected. A present
optional output role with no drafts has an empty lineage
list; an omitted role appears in neither result dictionary.

### Output-to-output edges

A metric derived from a co-produced dataset declares that dataset's output
index. Finalization resolves the index to an artifact ID without matching names.
The operation can use the index returned by `add_artifact` or construct a
`LineageMapping` itself.

A comparison score can declare both a newly generated candidate and an
independent input reference as parents. Its contract lists both namespaces;
the result supplies an input ID or exact input reference and a sibling-output
index. These parents form one joint derivation. Listing a role in both
namespaces requires a parent from each unless that name is in
`optional_parent_roles`.

### Config ancestry

A config containing `{"$artifact": X}` can deliver X as a local path through
config materialization or as a typed dependency through explicit reference
resolution. Its producing operation separately declares `X -> config`
using the ordinary input-role contract. Several referenced parents can share a
role; an operation may call `get_artifact_references()` and deduplicate the IDs
when constructing its declarations. The executor never scans config contents
for missing edges. Config-producing operation tests should assert the intended
parent set as well as the resolved dependencies. See
[Read typed config dependencies](../how-to-guides/writing-creator-operations.md#read-typed-config-dependencies)
for phase retention and portable preparation.

`IngestPipelineStep` imports artifacts as new roots with new semantic IDs. It
preserves their content and does not rewrite embedded references. A config whose
required references still name artifacts in the source store cannot be accepted
unless those exact referents are available in the destination. Importing a
re-drafted copy of the referenced artifact does not preserve its original ID.

### Optional filename matching

An operation whose tool encodes parent identity in output filenames can call
`match_outputs_to_inputs_by_stem` from `artisan.operations.lineage`. The operation
supplies candidate names and IDs, chooses their role, and uses the returned IDs
to declare parents. Executors never call this helper.

(the-algorithm)=
#### The algorithm

The helper normalizes basenames and compound extensions, tries exact stems,
then the longest eligible prefix. A prefix cannot split a numeric suffix:
`design_1` does not match `design_10`. At the first matching level, several
distinct IDs raise an ambiguity error; the helper never falls back to a shorter
prefix. Missing matches also raise. Repeated identical candidates are harmless.

This is useful only when the operation knows its naming convention is sufficient.
Other tools can return an operation-specific manifest linking relative output
paths to exact input IDs. The operation writes and reads that manifest; Artisan
has no generic manifest or filename-to-parent discovery step.

## The lineage pipeline

```text
Operation declarations -> validate roles and exact references
                       -> finalize drafts in their original order
                       -> resolve indices to artifact IDs
                       -> label declared parent sets and attach types
                       -> stage provenance records
```

Resolution uses input IDs and exact output indices. Type enrichment uses the
already-loaded creator inputs or a bulk curator type lookup; unknown types fail.
Neither phase reads names or source content to discover parents. The existing
artifact edge table stores resolved IDs, types, roles, and execution context.

## Lineage validation

Output validation checks roles, artifact types, and required outputs. Integrity
validation checks role-key coverage, target and sibling indices, source-kind
agreement with the static contract, input membership in the named role, and
duplicate exact declarations. Two different parents in one role are valid.

Completeness validation requires every derived output occurrence to have a
parent from every listed role except those in `optional_parent_roles`. Roots
must have no mappings. These checks run before recording success or staging
artifact edges. Filenames, references embedded in configuration, and the order
in which inputs were paired for dispatch do not establish parentage.

Structural validation cannot decide whether the author selected the scientifically
correct parents. That responsibility belongs to the operation and its tests.

---

## Edge types

Artifact provenance has directed parent-to-derived relations. Retained creator
results address exact occurrences; public content-level graph views can project
those relations onto artifact IDs. Curator evidence also uses
`ArtifactProvenanceEdge` records.

Four edge patterns appear in practice:

| Pattern | Description | Example |
|---------|-------------|---------|
| Input -> Output | Standard derivation | `sample_001.csv` -> `sample_001_transformed.csv` |
| Output -> Output | Same-execution derivation | `data_001.dat` -> `data_001_metrics.json` |
| Co-input -> Output | Joint derivation (shared `group_id`) | `{dataset_a, dataset_b}` -> `comparison_report` |
| Config reference | Configuration referencing an artifact | `referenced_artifact` -> `execution_config` |

All parents declared for one output occurrence form one joint derivation.
This applies equally to input parents, sibling outputs, and explicitly declared
config parents. Config edges support “what configs used this artifact?” queries.

---

## Co-input edges and joint derivation

Co-input edges record jointly necessary parents. A comparison of two datasets,
for example, depends on both datasets.

The author declares the complete parent set for each output occurrence. Artisan
labels every set of several unique parents as one joint derivation. Independent
derivations need separate output occurrences and declarations, even if they
finalize to the same artifact ID. Authors do not supply a grouping hash.

| Scenario | Subset test | Edge pattern |
|----------|-------------|--------------|
| Filter pass-through | Route an existing artifact | No new derivation |
| Batch processing 1:1 | Each input independently | Independent |
| Compare(dataset_a, dataset_b) | Requires both datasets | Co-input |
| Aggregate({d1, d2, d3}) | Requires all inputs | Co-input |
| Join(left_table, right_table) | Requires both tables | Co-input |

All exact parents of an output occurrence belong to that derivation. Equal
content from separate producers does not erase producer attribution. Content-level
edge views may assign a `group_id` to joint parents for graph display; that
display label is not the identity of the original occurrences.

### How multi-input pairing works

Operations declare how inputs across roles should be
[paired](operations-model.md#pairing-strategies) via a `group_by` class
variable. The orchestrator pairs inputs before dispatch. Its group identifiers
serve batching and cache identity; artifact edge groups are calculated separately
from the operation’s declared parent sets. For example, `S+A -> P` and `S+B -> P`
retain distinct derivations even when P has the same semantic artifact ID.

---

## Composite provenance

A composite declares ordinary operation lineage and selects its retained outputs
with `ctx.output`. Its children do not become separate pipeline steps. Artisan
keeps the selected outputs and any required support artifacts, preserving exact
relationships among them and collapsing paths through discarded intermediates.

For prediction followed by measurement, exporting both preserves
`inputs → structure → metric`. In an iterative search, exporting only the final
structure and a metric keeps the overall input-to-output ancestry without storing
every intermediate structure. A metric containing iteration history remains an
ordinary metric; its content and declared parents belong to the operation.

Collapsed ancestry does not invent a direct association. Only actual retained
direct relations and frozen dependency context supply associated inputs.

---

## Storage layout

Provenance and result ownership span several evidence tables:

| Table | Path | Contents |
|-------|------|----------|
| Artifact edges | `provenance/artifact_edges` | Artifact-to-artifact derivation edges (`ArtifactProvenanceEdge` records) |
| Execution edges | `provenance/execution_edges` | Artifact-to-execution consumption/production edges (`ExecutionEdge` records) |
| Executions | `orchestration/executions` | Execution records with dual identity, timing, parameters, and status |
| Retained occurrences and relations | `provenance/retained_*` | Ordered role membership, exact producer attribution, direct relations, collapsed ancestry, and frozen context |
| Assignment decisions | `provenance/assignment_decisions` | Admission, winning delivery, cancellation, and selected cache sources |

All provenance data is written through the
[staging-commit pattern](storage-and-delta-lake.md#the-staging-commit-pattern):
workers stage Parquet files, and the orchestrator includes them in a logical
commit with its artifacts. Supported readers validate selected ownership,
membership, and completion. Auditing unrelated historical evidence requires an
explicit store audit.
Raw Delta reads bypass that boundary and can show incomplete physical writes.

---

## Visualization

Two graph views show pipeline structure and individual artifact history.

**Macro graphs** show the current succeeded and partial steps in the selected
run. Each step appears as an execution node and each output role as a data node.
Connections follow the exact source attempts named by the submitted output
references. When a source attempt is outside the selected steps, its output
role appears as a separate source node.

**Micro graphs** show individual artifacts and executions. Execution edges
show consumption and production. Lineage edges show artifact derivation,
including ancestry projected across discarded composite intermediates. A
run-scoped graph shows a separate participation node at each logical step
that reused an execution.

Both graphs lay out execution and data columns from left to right. The micro
graph uses dashed edges for connections that would otherwise pull nodes out of
their assigned columns, such as passthrough outputs that point to an earlier
artifact.

In Jupyter, the stepper captures one store view and renders cumulative micro
graphs by origin step. See [Visualize a selected run](../how-to-guides/inspecting-provenance.md#visualize-a-selected-run)
for graphs scoped to a run in a shared store.

---

## Querying provenance

**Backward queries** ("where did this come from?") start from a target artifact
and follow edges to its sources. A single hop returns direct parents; a
transitive walk returns all ancestors.

**Forward queries** ("what was derived from this?") start from a source artifact
and follow edges to its targets. A type filter limits the returned IDs and
can still reach them through artifacts of other types. For example, a query
can follow a CSV intermediate to find a metric derived from the original CSV.

**Bulk traversal** follows edges through a supplied DataFrame. Forward walks
return each reachable source–descendant pair once, including when several paths
converge on the same descendant. Backward walks select one nearest match
for each candidate ID. Use a single-artifact ancestry query when you need
the full ancestor set. For repeated queries over the whole visible graph, you
can load a forward or backward adjacency map once.

Artifact ancestry belongs to the shared store. To inspect what a particular
run executed or reused, select that run explicitly; artifact origin step
numbers alone do not identify its outputs. See
[Select the run you want to inspect](../how-to-guides/inspecting-provenance.md#select-the-run-you-want-to-inspect)
for run selection and practical queries.

---

## Terminology

| Context | Terms | Example |
|---------|-------|---------|
| Execution provenance | **inputs** and **outputs** | "The operation consumed inputs A, B and produced outputs D, E" |
| Artifact provenance | **source** and **target** | "Artifact D has source artifact A" (A is the parent, D is derived) |

---

## Cross-references

- [Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md) -- Practical guide to querying and visualizing provenance
- [Provenance Graphs Tutorial](../tutorials/08-analysis/01-provenance-graphs.ipynb) -- Interactive macro and micro provenance visualization
