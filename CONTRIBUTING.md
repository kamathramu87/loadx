# How to develop on this project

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
