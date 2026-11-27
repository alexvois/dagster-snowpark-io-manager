from collections.abc import Iterator

import pytest
from dagster import AssetKey, build_input_context, build_output_context, materialize
from snowflake.snowpark import Session

from dagster_snowpark_iomanager import (
    SnowparkIOManager,
    local_snowpark_session,
    snowpark_io_manager,
    table_name_for_asset,
)
from examples.local_pipeline import expected_table_rows, people, selected_people


@pytest.fixture
def session() -> Iterator[Session]:
    local_session = Session.builder.config("local_testing", True).create()
    try:
        yield local_session
    finally:
        local_session.close()


def test_table_name_is_derived_from_asset_key() -> None:
    assert table_name_for_asset(AssetKey("people")) == "PEOPLE"
    assert table_name_for_asset(AssetKey(["sales", "orders"])) == "SALES_ORDERS"


def test_round_trip(session: Session) -> None:
    manager = SnowparkIOManager(session)
    source = session.create_dataframe([[1, "Alice"], [2, "Bob"]], schema=["id", "name"])
    with build_output_context(asset_key=AssetKey(["demo", "people"])) as output:
        manager.handle_output(output, source)
        with build_input_context(upstream_output=output) as input_context:
            loaded = manager.load_input(input_context)
            assert loaded.schema == source.schema
            assert [tuple(row) for row in loaded.sort("ID").collect()] == [(1, "Alice"), (2, "Bob")]


def test_rejects_non_snowpark_output(session: Session) -> None:
    with build_output_context(asset_key=AssetKey("people")) as output:
        with pytest.raises(TypeError, match="Expected a Snowpark DataFrame, got list"):
            SnowparkIOManager(session).handle_output(output, [])


def test_requires_asset_keys(session: Session) -> None:
    manager = SnowparkIOManager(session)
    with build_output_context() as output:
        with pytest.raises(ValueError, match="asset key on the output"):
            manager.handle_output(output, session.create_dataframe([[1]], schema=["id"]))
    with build_input_context() as input_context:
        with pytest.raises(ValueError, match="upstream asset key"):
            manager.load_input(input_context)


def test_materializes_both_assets() -> None:
    result = materialize(
        [people, selected_people, expected_table_rows],
        resources={"snowpark_session": local_snowpark_session, "io_manager": snowpark_io_manager},
    )
    assert result.success
    assert {
        event.asset_key: event.step_materialization_data.materialization.metadata["table_name"].value
        for event in result.get_asset_materialization_events()
    } == {AssetKey("people"): "PEOPLE", AssetKey("selected_people"): "SELECTED_PEOPLE"}
    (check,) = result.get_asset_check_evaluations()
    assert check.passed
