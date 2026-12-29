# How to develop on this project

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
