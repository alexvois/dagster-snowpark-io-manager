"""Materialize and validate two Snowpark assets in a single local run."""

from dagster import (
    AssetCheckResult,
    Definitions,
    ResourceDefinition,
    ResourceParam,
    asset,
    asset_check,
    in_process_executor,
)
from snowflake.snowpark import DataFrame, Session
from snowflake.snowpark.functions import col

from dagster_snowpark_iomanager import local_snowpark_session, snowpark_io_manager


@asset
def people(snowpark_session: ResourceParam[Session]) -> DataFrame:
    """Create the source rows in the shared local session."""
    return snowpark_session.create_dataframe(
        [[1, "Alice"], [2, "Bob"], [3, "Carol"]], schema=["id", "name"]
    )


@asset
def selected_people(people: DataFrame) -> DataFrame:
    """Keep rows with IDs greater than one from the upstream table."""
    return people.filter(col("id") > 1)


@asset_check(asset=selected_people, blocking=True)
def expected_table_rows(snowpark_session: ResourceParam[Session]) -> AssetCheckResult:
    """Verify both persisted tables before Dagster closes the session."""
    source_rows = [tuple(row) for row in snowpark_session.table("PEOPLE").sort("ID").collect()]
    selected_rows = [
        tuple(row) for row in snowpark_session.table("SELECTED_PEOPLE").sort("ID").collect()
    ]
    return AssetCheckResult(
        passed=(
            source_rows == [(1, "Alice"), (2, "Bob"), (3, "Carol")]
            and selected_rows == [(2, "Bob"), (3, "Carol")]
        ),
        metadata={"people": source_rows, "selected_people": selected_rows},
    )


def demo_definitions(session_resource: ResourceDefinition) -> Definitions:
    """Register the demo assets and bind them to one Snowpark session resource."""
    return Definitions(
        assets=[people, selected_people],
        asset_checks=[expected_table_rows],
        resources={"snowpark_session": session_resource, "io_manager": snowpark_io_manager},
        executor=in_process_executor,
    )


defs = demo_definitions(local_snowpark_session)


def run_demo(session_resource: ResourceDefinition = local_snowpark_session) -> None:
    """Run the assets and table check in process with one shared session."""
    demo_definitions(session_resource).resolve_implicit_global_asset_job_def().execute_in_process()


if __name__ == "__main__":
    run_demo()
    print("Validated PEOPLE and SELECTED_PEOPLE.")
