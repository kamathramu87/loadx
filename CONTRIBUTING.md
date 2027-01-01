# Contributing to loadx

Bug reports, ideas and pull requests are welcome. By taking part you agree to the
[code of conduct](https://github.com/kamathramu87/loadx/blob/main/CODE_OF_CONDUCT.md).

- **Found a bug or miss something?** [Open an issue](https://github.com/kamathramu87/loadx/issues/new/choose).
- **Found a security problem?** Report it privately, as described in the
  [security policy](https://github.com/kamathramu87/loadx/blob/main/SECURITY.md).
- **Planning a larger change?** Open an issue first, so that we agree on the approach
  before you spend time on it. Small fixes can go straight to a pull request.

loadx has one maintainer, so a reply can take a while.

## Set up

You need [uv](https://docs.astral.sh/uv/getting-started/installation/), `make`, and Java 17,
which runs both PySpark 3.5 and 4. You do not need Databricks.

Fork the repository on GitHub, then:

```bash
git clone https://github.com/<your username>/loadx.git
cd loadx
make install
```

The dev container in `.devcontainer/` has all of this installed.

## Make a change

1. Create a branch from `main`.
2. Change the code, and add a test that fails without your change.
3. Update the page in `docs/` if the change affects users.
4. Run the checks:

   ```bash
   make check      # formatting, lint, types and dependencies
   make test       # all tests, on PySpark 3.5
   make docs-test  # only if you changed the docs
   ```

   `make check` skips files that git does not track, so `git add` new files first. The
   first `make test` downloads the Delta jars from Maven Central. While you work, run a
   single file with `uv run pytest tests/test_scd2_loader.py -v`.
5. Open a pull request against `main`, with one change per pull request.

GitHub runs the same checks, and also runs the tests on PySpark 4. To do that locally, use
`make test-spark4`.

The module layout and the reasons behind the design are in
[CLAUDE.md](https://github.com/kamathramu87/loadx/blob/main/CLAUDE.md). If you change what an
SCD2 load does in `loadx/scd2/transforms.py`, make the same change in `loadx/scd2/sql.py`,
which generates that load as SQL.

# For maintainers

You do not need the rest of this page to contribute.

## Running the integration tests on your own workspace

The Databricks Asset Bundle in `databricks.yml` builds this checkout into a wheel and
deploys the `loadx-integration` job (bundle key `scd2_integration`). Its serverless
notebook installs that wheel with `--no-deps` (Databricks supplies Spark), restarts
Python, and tests every loader against real Delta tables: SCD2, SCD1, overwrite,
append, generated SQL and CDC. It does not invoke pytest or import the source checkout. All
scenarios run even if one fails, and any failure then fails the job.

The notebook header selects serverless environment version 5, because version 1 has
Python 3.10 and loadx needs 3.11.

With a current Databricks CLI, `uv`, and workspace authentication configured:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev scd2_integration
```

The `dev` target uses the Azure workspace configured in `databricks.yml` and
`lakehouse_dev.bronze`. Override the scratch schema at deployment:

```bash
databricks bundle deploy -t dev --var test_schema=catalog.scratch_schema
databricks bundle run -t dev scd2_integration
```

To also test the generated SQL in a SQL warehouse, add `--var sql_warehouse=<warehouse ID>`
when deploying. The `dev` target skips those scenarios by default.

The `free` target runs the same job on a Databricks Free Edition workspace, from the
`Databricks integration` GitHub workflow. See
[the setup below](#running-the-integration-tests-on-databricks-free-edition).

Deployment builds a fresh wheel in `dist/bundle/` and synchronizes it with the
notebook. Library dependencies are intentionally not reinstalled in Databricks,
and source files in `loadx/` are excluded from workspace sync to ensure the tests
exercise the installed package. The notebook's `wheel_dir`, `test_schema`
and `sql_warehouse` parameters are populated by the bundle job.

Each scenario creates uniquely named `loadx_test_<uuid>` tables and drops only those
tables in cleanup. The checks cover:

- SCD2: creation, version updates, composite keys, replay, deletion and reappearance,
  incremental feeds, custom metadata, null open-end dates and pre-created targets.
- SCD1: updates, inserts, null values, replay, keys absent from the source, and several
  snapshots in one load.
- Overwrite: the whole table and a `replace_where` slice.
- Append: new and repeated rows, and an empty batch.
- Generated SQL: the same rows as `load()` after each of four snapshots, and the preview.
  The script runs on the job's serverless compute and, if `sql_warehouse` is set, in a
  SQL warehouse too.
- CDC: with and without history, late and repeated changes, custom operation codes, and
  records read from a real Delta change data feed.
- Invalid input, which must leave the table unchanged.

The notebook displays a results table. An interrupted job may leave
some of its test tables for manual cleanup.

The test schema must already exist and its backing storage must permit table
creation and writes. The job does not create schemas or change storage permissions.

## Running the integration tests on Databricks Free Edition

The `Databricks integration` workflow deploys the bundle's `free` target to a
[Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
workspace and runs the `loadx-integration` job there. It starts by itself when a merge to
`main` changes the library, the test notebook or the bundle, and you can also start it
from the Actions tab. Pull requests do not start it: they must not receive the
credentials, and Free Edition stops compute for the day once its quota is used. Check
that the latest run passed before a release. Free Edition is for non-commercial use only.

One-time setup:

1. Sign up for Free Edition.
2. In Databricks, open Settings > Identity and access, choose Manage next to Service
   principals, and add a new one named `loadx-github`. Copy its application ID.
3. On its Secrets tab, generate an OAuth secret.
4. In the SQL editor, let it create the test tables:

   ```sql
   GRANT USE CATALOG ON CATALOG workspace TO `<application ID>`;
   GRANT USE SCHEMA, CREATE TABLE ON SCHEMA workspace.default TO `<application ID>`;
   ```

5. Open SQL Warehouses, select the warehouse, choose Permissions, and give
   `loadx-github` the `Can use` permission. The job tests the generated SQL there.
6. In the GitHub repository settings, create an environment named `databricks-free`.
   Under deployment branches, allow only `main`, so that a workflow edited on another
   branch cannot read the secrets.
7. Add three secrets to that environment: `DATABRICKS_HOST`, the workspace address up
   to and including `.com`, `DATABRICKS_CLIENT_ID`, the application ID, and
   `DATABRICKS_CLIENT_SECRET`.

The OAuth secret expires after at most a year, and Databricks deletes it after 90 days
without use. Generate a new one and replace `DATABRICKS_CLIENT_SECRET` when that happens.

The test tables go in the `workspace.default` schema and are dropped after each
scenario. The workflow logs are public, so avoid printing account details in them. For
a failed run, open the job in Databricks to see which scenario failed.

## Running the example notebooks on Databricks

When a merge to `main` changes `examples/`, the `Example notebooks` workflow copies the folder to
`/Shared/loadx-examples` in the same Free Edition workspace. It then starts `run_all` there as a
one-time run and fails if a notebook fails. You can also start it from the Actions tab, for example
after a release, because the notebooks install loadx from PyPI.

It uses the same credentials as the integration tests and its own schema,
`workspace.loadx_examples_ci`. Let it create that schema once, in the SQL editor:

```sql
GRANT CREATE SCHEMA ON CATALOG workspace TO `<application ID>`;
```

Each copy replaces changes made to the notebooks there, so clone a notebook before editing it.
Notebooks that were renamed or deleted in the repository stay until you delete them by hand.

## Security checks and dependency updates

The `Security` workflow runs on every pull request, on every merge and each Monday:

- `make audit` compares every package in `uv.lock` with the known vulnerabilities on PyPI.
- CodeQL scans the Python code and the workflows. Its findings are on the repository's
  Security tab.

Dependabot (`.github/dependabot.yml`) opens weekly pull requests that update the Python
packages, GitHub Actions and pre-commit hooks. CI tests them like any other pull request,
and nothing merges by itself. Major versions of PySpark and Delta are left out, because
the `spark3` and `spark4` groups each stay on one.

If `make audit` fails, run `uv lock --upgrade-package <name>` for the package it names,
and raise the limit in `pyproject.toml` if that holds the fix back.

## Publishing releases

Update the version in `pyproject.toml` before releasing; PyPI versions cannot be
reused. Run `make check` and `make test` before publishing.

The GitHub publishing workflow runs when a GitHub release is published, or when
manually dispatched. It builds the package with `uv build` and uploads through
PyPI Trusted Publishing using the `pypi` GitHub environment.

To build and validate distributions locally without uploading:

```sh
make build-check
```

This replaces `dist/`, builds the wheel and source distribution, and runs
`twine check --strict` using Twine 7 through an isolated uv tool environment. Twine checks
package metadata and the README rendering; it does not test upload credentials
or whether the version is available on PyPI.

For a local upload, supply a PyPI API token through the exported
`UV_PUBLISH_TOKEN` environment variable, then run:

```sh
make publish
```

`make publish` rebuilds and validates before calling `uv publish`. It uploads to
PyPI by default. `make build-and-publish` is an alias for the same sequence.
The token is read directly by uv; do not commit it or put it in the Makefile.
The old `PYPI_TOKEN` variable is no longer used.
