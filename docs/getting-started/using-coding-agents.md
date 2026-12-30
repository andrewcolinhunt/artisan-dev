# Using Coding Agents

Use your coding agent with Artisan's shared project instructions and skills to
author reusable artifact types, operations, composites, and pipelines, and to
inspect runs. Run inspection uses direct Python/Polars readers and the
ergonomic `artisan` CLI in the project's environment.

---

## Open the project in your coding agent

Set up Artisan using the [installation guide](installation.md), then open the
project directory in your coding agent. Use an agent that can read project files
and run commands in the project's environment.

Ask the agent to read `AGENTS.md` before making changes. It contains the shared
architecture, testing commands, code style, and Git conventions. Agents that
discover this file automatically can load it directly; otherwise, include its
path or contents in your request. The repository's `CLAUDE.md` and `GEMINI.md`
import the same instructions for their respective tools.

For example:

> Read AGENTS.md and inspect the existing operations. Use the pipeline-write
> skill to build a pipeline that generates data, transforms it, and filters by
> median score. Run it and verify the results.

---

## Artisan skills

| Skill | Description |
|-------|-------------|
| `artifact-write` | Scaffold or review a custom artifact model and its registration |
| `operation-write` | Scaffold or review an `OperationDefinition` subclass |
| `composite-write` | Scaffold or review a `CompositeDefinition` subclass |
| `pipeline-write` | Scaffold a pipeline script composing operations |
| `pipeline-operate` | Inspect runs, diagnose failures, explain cache reuse, trace lineage, evaluate cohorts, compare runs, or replay executions |

Ask for a skill by name in your request. Some agents also provide a skill picker
or command syntax; use the mechanism supported by your agent.

### How skills are discovered

The canonical skill packages live in `skills/` at the repository root. Each has
a `SKILL.md` entry point and may include supporting files, such as `references/`.
The `.agents/skills/` directory contains symlinks to these packages for agents
that support that discovery location. The `.claude/skills/` directory provides
the same links for Claude Code.

If your agent does not discover these directories, ask it to read the relevant
entry point, such as `skills/operation-write/SKILL.md`, and follow its referenced
files. Native skill installation is optional when the agent can read the files
directly.

### Downstream repos

All five Artisan skills are bundled inside the `dexterity-artisan` wheel and
discovered automatically alongside downstream packages that register the
`artisan.skills` entry-point group. In any project whose Python environment
includes Artisan (and optional domain packages), sync lockfile-matched copies
into your workspace:

```bash
# Default: materialize canonical copies into .agents/skills/ only
pixi run artisan skills sync

# Opt in to Claude Code projections (.claude/skills/ -> ../../.agents/skills/*)
pixi run artisan skills sync --claude

# Verify zero drift in CI or pre-commit (writes nothing, exits 1 on mismatch)
pixi run artisan skills sync --check
```

`artisan skills sync` writes deterministic copies into `.agents/skills/` and
records managed entries and sticky projections in
`.agents/skills/.artisan-skills.json` (with no host-specific paths or
timestamps). Unmanaged workspace-local skills in `.agents/skills/` or
`.claude/skills/` are preserved untouched; pass `--windsurf`, `--all-agents`,
`--copy`, `--no-claude`, or `--force` as needed.

You can also inspect installed skills directly without writing files:

```bash
pixi run artisan skills list
pixi run artisan skills show pipeline-write --topic modal-execution
pixi run artisan skills validate skills/
```

If you previously enabled the [optional Claude Code plugin](#optional-claude-code-plugin),
disable it when using `artisan skills sync --claude` so Claude Code does not
load duplicate skill entries from both sources.

### Inspect existing runs

Ask the agent to use `pipeline-operate` with a specific run or question, such as
"Explain why this run failed", "Why did step 2 miss cache?", or "Compare these
runs on confidence and RMSD paired by design ID." Supply the store path so the
agent selects the intended run evidence.

Inspect installed skills, operations, and stored runs directly from the
terminal (all commands support `--json` for structured output):

```bash
pixi run artisan skills list --json
pixi run artisan skills show pipeline-operate
pixi run artisan op list --load-module artisan.operations.examples
pixi run artisan runs --delta-root runs/delta --json
pixi run artisan status --delta-root runs/delta --json
pixi run artisan failures --delta-root runs/delta --json
pixi run artisan reuse <run_id> --delta-root runs/delta --step score --json
```

Pass repeatable `--load-module` flags when discovering or inspecting an
application's custom operations or artifact types. For full Polars analysis
tables, cohort filtering, paired run comparisons, and lineage projection, see
[Inspect Pipeline Results and Provenance](../how-to-guides/inspecting-provenance.md)
and [Export Pipeline Results](../how-to-guides/exporting-results.md). For the
lockfile policy used by CI and agents, see
[Reviewing lockfile changes](using-pixi.md#reviewing-lockfile-changes).

The skill distinguishes accepted step membership from artifact origin and
keeps unrounded values intact before threshold checks or aggregations. Read
commands alone do not launch or modify pipeline runs.

---

## What you can do

Ask the agent to inspect available operations, composites, and tests before
writing new code, passing `--load-module` for trusted application modules.
Reuse operations that fit the analysis; add or change an integration when
needed. See
[Make the operation discoverable](../how-to-guides/writing-creator-operations.md#make-the-operation-discoverable)
for registering and inspecting application operations.

Example requests:

- "Create a custom artifact type for binary content, with tests for persistence
  and hydration."
- "Write an operation that takes CSV files and computes column statistics."
- "Explain how artifact lineage works in this codebase."
- "Why did run `run-id` fail, and which outputs were accepted?"

---

## Personal instructions

Keep shared conventions in `AGENTS.md` and personal preferences in your agent's
local settings. Keep personal files out of version control; add an ignore rule
when needed.

---

(optional-claude-code-plugin)=
## Optional Claude Code plugin

For downstream projects using Claude Code, Artisan also publishes a plugin
through `.claude-plugin/marketplace.json`. Add these entries to the downstream
project's `.claude/settings.json`, preserving any existing settings:

```json
{
  "extraKnownMarketplaces": {
    "artisan": {
      "source": {
        "source": "github",
        "repo": "dexterity-systems/artisan"
      }
    }
  },
  "enabledPlugins": {
    "artisan@artisan": true
  }
}
```

The plugin exposes the same skills with namespaced commands such as
`/artisan:operation-write` and `/artisan:pipeline-operate`.

---

## Cross-references

- [Installation](installation.md) — Installing Artisan and configuring your environment
- [Orientation](orientation.md) — How the framework's concepts fit together
- [Positioning and Design Approach — Skills and checked software](../reference/positioning.md#skills-and-checked-software) — How skills, checked contracts, and coding agents divide work
