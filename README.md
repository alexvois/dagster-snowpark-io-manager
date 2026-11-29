# Dagster Snowpark IOManager

A reference implementation of a Dagster IOManager that persists Snowpark
DataFrames as tables and loads them into downstream assets. Run the demo
offline with Snowpark Local Testing or connect to a Snowflake scratch schema.

![Dagster lineage from people to selected_people, with both assets materialized and the downstream check passed](docs/images/asset-lineage.png)

*Dagster asset lineage after a successful materialization.*

## How it works

Each run shares one Snowpark session across both assets and the custom
IOManager. The IOManager overwrites the output table, records its name in
`table_name` metadata, and loads the upstream table for the downstream asset.
It joins asset key components with underscores and uppercases the result.
For example, `["sales", "orders"]` maps to `SALES_ORDERS`. Use keys that produce
unique, valid unquoted Snowflake identifiers. `["sales_orders"]` maps to the
same table as `["sales", "orders"]`.

The IOManager supports unpartitioned assets and full-table overwrites.
Incremental writes, schema evolution, transactions, dynamic database or
schema routing, and other DataFrame types are outside its scope.

## Testing and Running Examples

The unit tests, live Snowflake integration tests, Dagster asset
materializations, and asset checks were manually validated on macOS, Windows,
and Linux. GitHub Actions runs the default test suite on Ubuntu with Python
3.12 and skips the live test.

### Install and run offline

From the repository root, activate a Python 3.12 environment and run:

```sh
python -m pip install -e ".[dev]"
python -m pytest -q -m "not snowflake"
python -m examples.local_pipeline
```

The install includes Dagster, Snowpark's `localtest` extra, pytest, and a
compatible `dagster-webserver` for the UI. If Make is available, use
`make install`, `make demo`, and `make test`. The Makefile uses
`.venv/bin/python` when present and otherwise uses `python` from your
environment. `make test` runs the default pytest selection, which skips the
live test unless `SNOWPARK_TEST_CONNECTION` is set.

The local demo materializes `PEOPLE` and `SELECTED_PEOPLE`. The first table
contains Alice, Bob, and Carol, and the second contains Bob and Carol. A
blocking check verifies both tables before the local session closes. Local
tables disappear at the end of each run.

### Configure a live Snowflake profile

Keep `connections.toml` outside the repository. The Snowflake Python Connector
uses `~/.snowflake/connections.toml` if that directory exists, or
`connections.toml` in the directory specified by `SNOWFLAKE_HOME` if set.
Otherwise, use the platform default. [Snowflake connection profile documentation](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-connect#connecting-using-the-connections-toml-file)

| Platform | Default location |
| --- | --- |
| macOS | `~/Library/Application Support/snowflake/connections.toml` |
| Linux | `~/.config/snowflake/connections.toml` (respects XDG configuration) |
| Windows | `%LOCALAPPDATA%\snowflake\connections.toml` |

Replace the placeholders with values for your account and use a dedicated
scratch schema.

```toml
[snowpark_demo]
account = "YOUR_ORG-YOUR_ACCOUNT"
user = "YOUR_SNOWFLAKE_LOGIN_NAME"
authenticator = "OAUTH_AUTHORIZATION_CODE"
role = "YOUR_TEST_ROLE"
warehouse = "YOUR_TEST_WAREHOUSE"
database = "YOUR_TEST_DATABASE"
schema = "YOUR_SCRATCH_SCHEMA"
```

Use `OAUTH_AUTHORIZATION_CODE` when the account allows Snowflake OAuth for
local applications, including supported OIDC sign-in options such as
**Sign in with Google**. Use `externalbrowser` for configured SAML browser
SSO. Other authentication methods can be configured in the profile as
supported by the connector and your account policy. [Snowflake OAuth for local applications](https://docs.snowflake.com/en/user-guide/oauth-local-applications) · [OIDC sign-in options](https://docs.snowflake.com/en/user-guide/admin-security-fed-auth-oidc)

The profile role needs `USAGE` on the warehouse, database, and schema, plus
`CREATE TABLE` on the scratch schema. Use a role that owns the demo tables
if they already exist and are safe to replace. The live CLI and UI overwrite
`PEOPLE` and `SELECTED_PEOPLE` and leave them in Snowflake for inspection.
The integration test creates and drops its own uniquely named tables.

### Run the live test or CLI example

Set the variables in the shell where you run the commands. Use
`SNOWPARK_TEST_CONNECTION` for pytest and `SNOWPARK_CONNECTION_NAME` for the
live Dagster UI. Both values refer to the profile header in `connections.toml`.

**Bash or Zsh**

```bash
export SNOWPARK_TEST_CONNECTION=snowpark_demo
export SNOWPARK_CONNECTION_NAME=snowpark_demo
```

**Windows PowerShell**

```powershell
$env:SNOWPARK_TEST_CONNECTION = "snowpark_demo"
$env:SNOWPARK_CONNECTION_NAME = "snowpark_demo"
```

**Windows Command Prompt**

```bat
set "SNOWPARK_TEST_CONNECTION=snowpark_demo"
set "SNOWPARK_CONNECTION_NAME=snowpark_demo"
```

Run the integration test from that shell:

```sh
python -m pytest -q -m snowflake
```

The live CLI example takes the profile name explicitly and requires the
overwrite flag:

```sh
python -m examples.live_pipeline snowpark_demo --overwrite-demo-tables
```

### Run the examples in Dagster UI

Start one code location at a time from the repository root. For the local
example, run:

```sh
dagster dev -m examples.local_pipeline
```

For the live example, set `SNOWPARK_CONNECTION_NAME` in the same shell as
shown above, then run:

```sh
dagster dev -m examples.live_pipeline
```

1. Open [Dagster UI](http://localhost:3000) and go to **Assets**. Open the
   asset graph to see how `people` feeds `selected_people`.
2. Select both assets and choose **Materialize selected**. The local example
   needs both assets and the check in the same run. For a live run, complete
   browser sign-in if prompted.
3. Open the run to inspect execution events and `table_name` metadata. On
   `selected_people`, open **Checks** to see the `expected_table_rows` result
   and the rows it verified.

![Successful Dagster run for two assets, with execution events and a passing expected_table_rows check](docs/images/live-materialization.png)

*Example Dagster run with both materializations and a passing row check.*

### Troubleshooting

| Symptom | What to check |
| --- | --- |
| `dagster` is missing or the webserver cannot start | Activate the Python 3.12 environment and rerun `python -m pip install -e ".[dev]"` from the repository root. |
| The live test is skipped | Set `SNOWPARK_TEST_CONNECTION` in the same shell and run `python -m pytest -q -m snowflake`. |
| The connection profile cannot be found | Check the file location and ensure the profile header matches the CLI argument or environment variable. For the live UI, restart `dagster dev` after changing the shell environment. |
| A live run waits for browser authentication | Check for a sign-in tab on the machine running the command. Confirm that the profile's authenticator matches the account's enabled OAuth or SAML flow. |
