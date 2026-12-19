# Using Pixi

Pixi manages Artisan's environments, dependencies, and tasks. For general Pixi
documentation, see the
[official getting started guide](https://pixi.sh/latest/getting_started/).

---

## Running commands in an environment

Choose the environment for your task:

| Environment | Flag | What it includes | When to use it |
|-------------|------|------------------|----------------|
| `default` | *(none)* | Python 3.12, Artisan, scientific stack | Running pipelines and scripts |
| `dev` | `-e dev` | Everything in default + pytest, ruff, ipython, build tools, read-only MCP server | Testing, formatting, debugging |
| `docs` | `-e docs` | Everything in default + jupyter-book, Node.js | Building documentation |

```bash
# Run a command in the default environment
pixi run python script.py

# Run a command in a named environment
pixi run -e dev pytest
pixi run -e docs docs-build
```

All environments share a single solve group, so package versions are consistent
across them. `mcp` is a feature included in `dev`, not a separate environment.
For local development, ordinary Pixi commands use or refresh the lockfile as
needed. CI and agents use `--locked` for tasks unrelated to environment changes;
see [reviewing lockfile changes](#reviewing-lockfile-changes).

After installing an environment, run `setup` there to prepare Graphviz. Git
hooks and notebook kernels have separate tasks with explicit side effects:

```bash
pixi install -e dev
pixi run -e dev setup
pixi run -e dev install-hooks
pixi run -e dev install-kernel  # Only when using notebooks
```

`setup` is safe to repeat and only prepares the selected environment.
`install-hooks` installs this repository's pre-commit hook. `install-kernel`
registers a user **Artisan** kernel pointing to the environment that ran it;
running it again from another environment replaces that kernel registration.

---

## Opening an interactive shell

If you usually use `conda activate` or activate a Python virtual environment,
`pixi shell -e dev` opens a shell for Artisan development. For a single
command, `pixi run -e dev python --version` runs Python in that environment,
much as `uv run python --version` does in a uv project.

```bash
pixi shell                 # Default environment
pixi shell -e dev          # Dev environment (pytest, ruff, ipython)
pixi shell -e docs         # Docs environment (jupyter-book, node)
```

Inside a Pixi shell, commands run directly without the `pixi run` prefix:

```bash
$ pixi shell -e dev
(dexterity-artisan:dev) $ pytest tests/artisan/storage/
(dexterity-artisan:dev) $ ruff check src/
(dexterity-artisan:dev) $ exit      # Return to your regular shell
```

Each terminal can use a different environment.

---

## Working across multiple projects with workspaces

Workspaces let you run tasks across Pixi projects without changing directories.

```bash
# Register a workspace member (name comes from pyproject.toml)
cd /path/to/repo
pixi workspace register

# Or set the name explicitly
pixi workspace register --name custom-name

# Run tasks or open a shell from anywhere
pixi run -w workspace-name task-name
pixi shell -w workspace-name
```

---

## Adding new dependencies

Artisan uses both conda-forge (for Python, system libraries) and PyPI (for
Python-only packages). Use `--pypi` for pure-Python packages and bare `pixi add`
for everything else.

```bash
# Add a conda-forge package to the default feature
pixi add numpy

# Add a PyPI package
pixi add --pypi requests

# Add to a specific feature (dev or docs)
pixi add --feature dev --pypi icecream
pixi add --feature docs nodejs

# Pin a version
pixi add "numpy>=1.24,<2"
pixi add --pypi "requests>=2.31"
```

After adding a dependency, `pixi.lock` updates automatically. Commit both
`pyproject.toml` and `pixi.lock` together.

---

(reviewing-lockfile-changes)=
## Reviewing lockfile changes

Keep `pixi.lock` in version control. Changes to dependencies, Python requirements,
or supported platforms can require a refresh. Use the existing lockfile when
resolving them, then review the changes:

```bash
pixi lock
git diff -- pyproject.toml pixi.lock
```

With Pixi 0.83.0, comments and task-only edits do not require relocking. Artisan's
version is a tracked value in `pyproject.toml`; source edits, commits, and dirty
working trees do not change it. A version-only edit does not require a lockfile
update; the lock records the local package's dependency requirements.

Check that lockfile changes match the intended manifest edits, including any
dependency version or source changes. Commit required updates with the manifest.
For unexpected changes, investigate the cause before restoring anything. Avoid
deleting the lockfile or running a broad dependency update just to refresh local
package metadata.

CI and agent tasks that should not rewrite the lockfile use `--locked`:

```bash
pixi run --locked -e dev test-unit
```

If this reports a stale lockfile after an intentional manifest edit, refresh
and review it using the commands above, then rerun the check.

After changing the package version, `pixi install` or the next `pixi run`
synchronizes the installed metadata, including in locked mode. Add `-e dev` or
`-e docs` for the environment you use. Editable source code changes need no
reinstall. See [release preparation](https://github.com/dexterity-systems/artisan/blob/main/CONTRIBUTING.md#package-versions-and-releases)
for when to change the package version.

---

## Using a local copy of a dependency

To work on a dependency's source, point Pixi at a local clone. Add a path
override to `pyproject.toml`:

```toml
[tool.pixi.pypi-dependencies]
some-package = { path = "/path/to/your/local-clone", editable = true }
```

With `editable = true`, Python picks up source changes without a reinstall.

Run `pixi install` to resolve the intentional dependency change. When you're
done, remove the override and run `pixi install` again to resolve the published
dependency. Review and commit `pyproject.toml` and `pixi.lock` together for each
dependency change you keep.

---

## Cross-references

- [Installation](installation.md) — First-time setup and IDE configuration
- [Contributor Tasks](../contributing/contributor-tasks.md) — Test suites, release commands, and documentation tasks
- [Tooling Decisions](../contributing/tooling-decisions.md) — Why Artisan uses Pixi
- [Pixi documentation](https://pixi.sh/latest/) — Full reference for all Pixi commands
