# Dagster Snowpark IOManager

A small reference project that materializes Dagster assets as Snowpark Python
tables and loads those tables into downstream assets as Snowpark DataFrames.
The local demo and default test suite run offline with Snowpark Local Testing.
The live demo and opt-in integration test use a named Snowflake connection.

## Quick start

From the repository root, use an active Python 3.12 environment.

```sh
python -m pip install -e '.[dev]'
python -m examples.local_pipeline
python -m pytest -q
```

If Make is available, use `make install`, `make demo`, and `make test` for the
same commands. The Makefile uses `.venv/bin/python` when available, or
`python` from your active environment.

The demo materializes `PEOPLE` and `SELECTED_PEOPLE`. An asset check reads both
tables before resource teardown and verifies that the first contains Alice,
Bob, and Carol, and the second contains Bob and Carol.

## Dagster UI

From the repository root, activate the Python environment where you installed
`.[dev]`. This command is the same on macOS, Windows, and Linux:

```sh
dagster dev -m examples.local_pipeline
```

Open [Dagster UI](http://localhost:3000), go to **Assets**, and open the
asset graph. It shows `people` upstream of `selected_people`. Select both
assets and choose **Materialize selected**. The local Snowpark tables exist
only for that run, so launch both assets and their check together.

After the run, open each asset's materialization event to see the
`table_name` metadata. Open **Checks** on `selected_people` to see the
`expected_table_rows` result and the rows it verified.

## How it works

Dagster's `snowpark_session` resource creates one local Snowpark session for
the in-process run and closes it at teardown. The source asset uses that
session to create its DataFrame. The custom `io_manager` overwrites each asset
table through the DataFrame writer, records the table name in Dagster output
metadata, and loads the upstream table through the same session.

The manager joins asset key path components with underscores and uppercases
the result. For example, `["sales", "orders"]` maps to `SALES_ORDERS`.
Choose keys that produce valid unquoted Snowflake identifiers and unique table
names. Keys such as `["sales_orders"]` and `["sales", "orders"]` collide.
Local tables are scoped to the session and disappear at teardown.

See the [Dagster IOManager API](https://dagster.io/docs/api/dagster/io-managers)
and [Snowpark Local Testing guide](https://docs.snowflake.com/en/developer-guide/snowpark/python/testing-locally).

## Scope

The manager supports unpartitioned Snowpark DataFrame assets and full-table
overwrite. Partition handling, incremental writes, schema evolution,
transactions, database or schema routing, raw SQL, and other DataFrame types
are outside this example's scope. The local demo requires in-process execution
and has no cross-run storage.

Tested on macOS with Python 3.12.13, Dagster 1.13.29 and 1.13.31, Snowpark Python 1.58.0,
and pytest 9.2.0.

## Optional live Snowflake test

In Snowsight, copy your account identifier and find your Snowflake login name.
Use a dedicated scratch schema and a role with USAGE on its database, schema,
and warehouse plus CREATE TABLE on the scratch schema. The demo overwrites
`PEOPLE` and `SELECTED_PEOPLE` in that schema and leaves them there for inspection.

Add a named profile to your Snowflake connector's `connections.toml` outside
the repo. On macOS the connector uses `~/.snowflake/connections.toml` if that
directory exists. Otherwise it uses
`~/Library/Application Support/snowflake/connections.toml`.

```toml
[snowpark_demo]
account = "ORG-ACCOUNT"
user = "YOUR_SNOWFLAKE_LOGIN_NAME"
authenticator = "OAUTH_AUTHORIZATION_CODE"
role = "YOUR_TEST_ROLE"
warehouse = "YOUR_TEST_WAREHOUSE"
database = "YOUR_TEST_DATABASE"
schema = "YOUR_SCRATCH_SCHEMA"
```

For Snowsight's **Sign in with Google** (OIDC), the profile above uses
Snowflake's built-in OAuth integration for local applications. Your account
must allow this flow and the chosen role. If your organization uses Google
Workspace as a SAML identity provider for Snowflake, use
`authenticator = "externalbrowser"` instead.
See [Snowflake OAuth for local applications](https://docs.snowflake.com/en/user-guide/oauth-local-applications)
and [OIDC sign-in options](https://docs.snowflake.com/en/user-guide/admin-security-fed-auth-oidc).

After installation, run this from the repo root in your Python environment and
complete sign-in in the browser.

```sh
python -m examples.live_pipeline snowpark_demo --overwrite-demo-tables
```

A successful run materializes both
assets through the custom IOManager, and reads back both tables to verify
their rows.

To launch the live code location, stop the local dev server and set
`SNOWPARK_CONNECTION_NAME` to your named profile before starting Dagster.
Use a scratch schema because UI materialization overwrites the same two
demo tables as the live CLI.

On macOS and Linux:

```sh
export SNOWPARK_CONNECTION_NAME=snowpark_demo
dagster dev -m examples.live_pipeline
```

On Windows PowerShell:

```powershell
$env:SNOWPARK_CONNECTION_NAME = "snowpark_demo"
dagster dev -m examples.live_pipeline
```

Follow the same steps in the UI to materialize both assets. If the connector
prompts for OAuth sign-in, complete it in the browser when the run starts.
Run Dagster on the machine where you can complete that sign-in.

For an automated integration test using the same profile, run this on macOS
or Linux:

```sh
SNOWPARK_TEST_CONNECTION=snowpark_demo python -m pytest -q -m snowflake
```

On Windows PowerShell:

```powershell
$env:SNOWPARK_TEST_CONNECTION = "snowpark_demo"
python -m pytest -q -m snowflake
Remove-Item Env:SNOWPARK_TEST_CONNECTION
```

The test creates two uniquely named tables in the profile's scratch schema
and drops them during teardown. Without `SNOWPARK_TEST_CONNECTION`, pytest
skips the live test.
