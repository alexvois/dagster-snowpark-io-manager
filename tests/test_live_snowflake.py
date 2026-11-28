import os
from uuid import uuid4

import pytest
from dagster import AssetKey, build_resources, materialize

from dagster_snowpark_iomanager import (
    snowpark_io_manager,
    table_name_for_asset,
)
from examples.live_pipeline import defs as live_defs
from examples.local_pipeline import people, selected_people


@pytest.mark.snowflake
def test_materializes_and_loads_snowflake_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    connection_name = os.environ.get("SNOWPARK_TEST_CONNECTION")
    if not connection_name:
        pytest.skip("Set SNOWPARK_TEST_CONNECTION to a named Snowflake scratch profile.")
    monkeypatch.setenv("SNOWPARK_CONNECTION_NAME", connection_name)

    prefix = f"dagster_it_{uuid4().hex}"
    keys = {asset.key: AssetKey([prefix, *asset.key.path]) for asset in (people, selected_people)}
    assets = [
        asset.with_attributes(asset_key_replacements=keys)
        for asset in (people, selected_people)
    ]
    tables = {key: table_name_for_asset(key) for key in keys.values()}
    source_table = tables[keys[people.key]]
    downstream_table = tables[keys[selected_people.key]]

    with build_resources({
        "snowpark_session": live_defs.resources["snowpark_session"],
    }) as resources:
        session = resources.snowpark_session
        try:
            result = materialize(
                assets,
                resources={"snowpark_session": session, "io_manager": snowpark_io_manager},
            )
            assert result.success
            assert {
                event.asset_key: event.step_materialization_data.materialization.metadata[
                    "table_name"
                ].value
                for event in result.get_asset_materialization_events()
            } == tables

            source = session.table(source_table)
            downstream = session.table(downstream_table)
            assert source.columns == downstream.columns == ["ID", "NAME"]
            assert [tuple(row) for row in source.sort("ID").collect()] == [
                (1, "Alice"), (2, "Bob"), (3, "Carol")
            ]
            assert [tuple(row) for row in downstream.sort("ID").collect()] == [
                (2, "Bob"), (3, "Carol")
            ]
        finally:
            for table in tables.values():
                session.sql("DROP TABLE IF EXISTS IDENTIFIER(?)", params=[table]).collect()
