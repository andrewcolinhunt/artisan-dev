# Contributing to Artisan

Set up a development environment, make a focused change, and run the relevant
checks before opening a pull request.

Follow the [committed-content policy](AGENTS.md#committed-content) for source,
documentation, examples, and generated artifacts.

---

## Before you start

**Bug fixes** are always welcome as pull requests — no prior discussion needed.

**For anything larger** (new features, refactors, API changes), please
**open a discussion or issue first** before investing significant effort. We ask
contributors to propose a short design document outlining:

- The problem or use case
- Proposed approach and alternatives considered
- Any API or schema changes

Wait for feedback on the proposal before implementing it.

---

## Development setup

### Prerequisites

- [Pixi 0.83.0](docs/getting-started/installation.md) supplies Python and the
  project dependencies.

### Getting started

```bash
git clone https://github.com/dexterity-systems/artisan.git
cd artisan
pixi install -e dev
pixi run -e dev setup
```

### Working in multiple worktrees

Run Pixi from the Git worktree you are editing. In each new worktree, install
its own development environment and check which Python and Artisan it uses.

```bash
cd /path/to/your/worktree
pixi install -e dev
pixi run -e dev python -c "import sys, artisan; print(sys.executable); print(artisan.__file__)"
```

Both paths should point into that worktree. Sharing or copying another
worktree’s `.pixi/envs/` can load Artisan from the wrong checkout. Pixi’s
package cache already shares downloads across worktrees.

### Environments

| Environment | Activate with | Purpose |
| --- | --- | --- |
| `default` | `pixi run …` | Core runtime for pipelines |
| `dev` | `pixi run -e dev …` | Testing, linting, formatting, notebooks, read-only MCP server |
| `docs` | `pixi run -e docs …` | Documentation building (Jupyter Book 2) |

### Install pre-commit hooks

```bash
pixi run -e dev install-hooks
```

This runs linting, formatting, type checks, repository hygiene checks
(`check-repo-hygiene`), and doc/metadata checks (`blacken-docs`, `codespell`,
`validate-pyproject`, `sp-repo-review`) automatically on every commit.

---

## Making changes

### Workflow

1. Fork the repository and create a branch from `main`.
2. Make your changes in small, focused commits.
3. Add or update tests for any changed behavior.
4. Run the checks below before pushing.
5. Open a pull request against `main`.

### Running tests

```bash
pixi run -e dev test
```

This runs unit, integration (including `large_deposit` RSS qualification on
Linux), Docker container, and local notebook tests. A local Docker engine is
required and checked before tests start; the Docker test image is prepared
automatically. Modal tests and notebooks run separately.
See the [development tasks](docs/contributing/contributor-tasks.md#dev-environment)
for the focused suites and their resource requirements.

When changing documentation, follow the
[documentation guide](docs/contributing/writing-docs.md): verify the examples'
outcomes and build the site. Keep exact API descriptions with the source;
guides should explain tasks and relevant behavior.

### Formatting and linting

```bash
pixi run -e dev fmt               # Ruff format + lint with auto-fix
```

### Pre-commit (all checks)

```bash
pixi run -e dev pre-commit run --all-files
```

---

## Pull request guidelines

- Fill out the pull request template.
- Keep pull requests focused — one concern per PR.
- Include tests for new functionality.
- Make sure CI passes before requesting review.
- Update documentation if you change user-facing behavior.

---

## Package versions and releases

`[project].version` in `pyproject.toml` is the version source. Development uses
`0.2.0.dev0` until release preparation; ordinary commits and feature branches do
not bump it. `artisan.__version__` reads the installed distribution metadata.
After changing the version, `pixi install` or the next `pixi run` synchronizes
the installed metadata. Editable Python source changes need no reinstall.

To prepare a release, using `0.2.0` as the example:

1. Set `[project].version` to `"0.2.0"` and update the changelog.
2. Run `pixi install -e dev` and complete the required checks. A version-only
   change does not require a lockfile update. If dependencies or environment
   requirements also changed, review and keep the required lockfile changes.
3. Build and validate the distributions. The `build-dist` task clears `dist/`
   before it builds.

   ```bash
   pixi run --locked -e dev build-dist
   pixi run --locked -e dev check-dist
   pixi run --locked -e dev python scripts/check_release.py v0.2.0
   ```

4. Commit the version, release notes, and any required lockfile changes together.
   Create the matching `v0.2.0` tag on that commit and publish its GitHub release.
   The release workflow checks the wheel and source distribution versions against the tag
   before uploading either artifact for publication.
5. After publication, advance to the next planned development version, run
   `pixi install -e dev`, and commit the version change.

Use the intended release number in each step. The checker requires exactly one
wheel and one source distribution in `dist/`, both for `dexterity-artisan` and
both matching the tag. A version identifies a release or development series;
record the Git commit separately when you need to identify a source checkout.

---

## Code style

- We use [Ruff](https://docs.astral.sh/ruff/) for linting and formatting.
- Use `from __future__ import annotations` as the first import. Ruff enforces
  this except for explicitly configured file-specific exceptions.
- Type annotations are expected. We run [mypy](https://mypy-lang.org/) in
  strict mode.
- Follow existing patterns in the codebase for naming, structure, and error
  handling.

---

## Reporting bugs

Use the [bug report template](https://github.com/dexterity-systems/artisan/issues/new?template=bug_report.yml)
on GitHub. Include:

- Steps to reproduce
- Expected vs. actual behavior
- Python version and OS
- Relevant logs or tracebacks

---

## Security vulnerabilities

**Do not open a public issue for security vulnerabilities.** See
[SECURITY.md](.github/SECURITY.md) for responsible disclosure instructions.

---

## License

By contributing, you agree that your contributions will be licensed under the
[BSD 3-Clause License](LICENSE).
