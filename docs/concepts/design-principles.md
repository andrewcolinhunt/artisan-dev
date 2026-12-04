# Design Principles

Artisan grew out of computational protein design. Getting a tool to work
reliably took substantial effort, and researchers wanted to use what they had
learned in other studies. They also needed to make decisions about earlier
inputs using results produced several steps later. The aim is for each
investigation to contribute both methods and evidence that other researchers
and coding agents can use.

> Research teams should be free to define the concepts they work with and choose their methods. The framework should make those methods easy to combine and run. Each run should preserve enough context for someone else to understand what happened, reproduce it, and build on it.

(shared-definitions-and-reusable-methods)=
## Shared definitions and reusable methods

A team might define a measurement as a value with units, a reference to the
sample, and the conditions under which it was taken. With that agreement, one
researcher can write a tool that produces measurements and another can write a
tool that compares them. Both use the same definition, even if they choose
different ways to analyze the data.

In Artisan, a package for a research field supplies those definitions. A tool
author uses them to specify what an *operation* accepts and produces. The
operation prepares inputs, runs the tool, and interprets its results. Its tests
stay with the integration, so another researcher can use the method without
having to learn the tool’s file conventions or write another parser.
See [Operations Model](operations-model.md).

Researchers can reuse one operation from a colleague’s study or package several
together as a composite. Because Artisan separates running an operation from
persisting a pipeline step, the same integration works at three levels:
directly in Python with `run_operation` or `Executor` without opening a store,
inside a bounded composite or configured `CalledOperation` loop under one
persistence boundary, or in a tracked `PipelineManager` run with durable
storage, caching, and remote execution. See
[Composites and Composition](composites-and-composition.md).

(using-results-in-later-work)=
## Using results in later work

Suppose a researcher transforms a collection of samples and scores the
transformed results. They want to select the **original samples** for
follow-up. Knowing that a tool read twenty samples and returned twenty scores
still leaves open which score belongs to which original sample.

As the analysis runs, Artisan records each operation’s inputs, settings, and
outputs. The operation declares which inputs contributed to each individual
result. A later step can follow those relationships from the scores back
through the transformations to select the original samples. Months later, a
colleague can query a read-only S3 store or an
[exported publication store](../how-to-guides/exporting-publication-stores.md)
with a different selection criterion, or open a stored archive for a later
non-concurrent run to evaluate an intermediate result without rerunning the
original analysis. Only one pipeline controller may mutate a store at a time.
See [Provenance System](provenance-system.md) and
[Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md).

The computational record shows which samples were selected. The researcher
supplies the reason for the choice, such as why a particular score justified
excluding a sample. The longer-term aim is to connect predictions, physical
experiments, and model updates so that someone examining an update can trace
it back to the observations and predictions that informed it.

See [Positioning and Design Approach](../reference/positioning.md) for the
design tradeoffs, coding-agent workflows, and current boundaries.
