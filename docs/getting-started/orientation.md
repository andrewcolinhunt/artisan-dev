# Orientation

Follow two CSV datasets through part of an Artisan pipeline. Each dataset has a
column of scores. After transforming the data, you want to keep the datasets
whose median score is above 0.15.

---

## How these docs are organized

| Kind | When to use it | What you'll find |
|------|---------------|------------------|
| **Tutorials** | Learn by running examples | Interactive notebooks; start here if you're new |
| **How-to Guides** | Complete a specific task | Recipes that assume you know the basics |
| **Concepts** | Understand behavior and tradeoffs | Explanations of the framework's design |
| **Reference** | Look up a fact | Terminology, public APIs, and links to source and docstrings |

---

## Core concepts

### Artifacts

An **artifact** is a piece of data that Artisan tracks. Each transformed CSV is
an artifact. The measurements calculated from it, including its median score,
form a second artifact. You can also define artifact types for your own data.
See [Create a New Artifact Type](../how-to-guides/creating-artifact-types.md).

### Operations

An **operation** does one piece of work in a pipeline. A **creator** computes
a result, such as a transformed dataset or its measurements. A **curator**
organizes data. For example, a filter passes selected datasets to the next
step. An ingestion curator can also create artifacts from files you supply.
See [Operations Model](../concepts/operations-model.md).

### Pipelines

A **pipeline** connects operations so the output of one step can feed another.
Here the transformation step produces the CSVs that the measurement step reads.
The filter uses each median to decide which transformed datasets go on to
refinement. Run the example in
[Your First Pipeline](../tutorials/01-getting-started/01-first-pipeline.ipynb).

If you often transform a dataset and score the result together, you can bundle
those computations into one reusable step called a **composite**. The filter
remains a separate step. See
[Composites and Composition](../concepts/composites-and-composition.md).

### Provenance

Suppose one execution calculates metrics for both transformed CSVs.
**Execution provenance** tells you which operation ran, the parameters it
used, and which artifacts it read and produced. **Artifact provenance** lets
you trace an individual result back to the input it came from.

```mermaid
flowchart LR
    A["Transformed CSV A"] -->|input to| E(["Calculate metrics"])
    B["Transformed CSV B"] -->|input to| E
    E -->|produced| MA["Metrics for A"]
    E -->|produced| MB["Metrics for B"]
    A -. source of .-> MA
    B -. source of .-> MB
```

One execution measured both datasets. The dotted lines show which CSV supplied
each set of metrics. The median in *Metrics for B* came from CSV B.
See [Provenance System](../concepts/provenance-system.md) for how Artisan
records these relationships.

### Storage

After the run ends, you can look up its accepted outputs, inspect the
execution that produced a measurement, and trace the measurement back to its
dataset. To do this for your own run, see
[Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md).
For how Artisan keeps those records, see
[Storage and Delta Lake](../concepts/storage-and-delta-lake.md).

---

## Where to go next

| Goal | Page |
|------|------|
| Agent-assisted development | [Using Coding Agents](using-coding-agents.md) |
| Build your first pipeline hands-on | [Tutorials](../tutorials/index.md) |
| Learn the framework in depth | [Concepts](../concepts/index.md) |
| Task-oriented recipes | [How-to Guides](../how-to-guides/index.md) |
