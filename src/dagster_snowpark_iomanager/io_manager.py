"""Persist Snowpark DataFrame assets in tables on a shared session."""

from collections.abc import Iterator

from dagster import (
    AssetKey,
    InitResourceContext,
    InputContext,
    IOManager,
    OutputContext,
    StringSource,
    io_manager,
    resource,
)
from snowflake.snowpark import DataFrame, Session


def table_name_for_asset(asset_key: AssetKey) -> str:
    """Join asset key components with underscores and uppercase the result."""
    return "_".join(asset_key.path).upper()


class SnowparkIOManager(IOManager):
    """Store asset outputs as Snowpark tables and load them as DataFrames."""

    def __init__(self, session: Session) -> None:
        self._session = session

    def handle_output(self, context: OutputContext, obj: object) -> None:
        """Overwrite the asset's table and record its name as output metadata."""
        if not context.has_asset_key:
            raise ValueError("SnowparkIOManager requires an asset key on the output.")
        if not isinstance(obj, DataFrame):
            raise TypeError(f"Expected a Snowpark DataFrame, got {type(obj).__name__}.")

        table_name = table_name_for_asset(context.asset_key)
        obj.write.mode("overwrite").save_as_table(table_name)
        context.add_output_metadata({"table_name": table_name})

    def load_input(self, context: InputContext) -> DataFrame:
        """Return a DataFrame for the upstream asset's table."""
        if context.has_asset_key:
            return self._session.table(table_name_for_asset(context.asset_key))

        upstream = context.upstream_output
        if upstream is None or not upstream.has_asset_key:
            raise ValueError("SnowparkIOManager requires an upstream asset key on the input.")
        return self._session.table(table_name_for_asset(upstream.asset_key))


@resource
def local_snowpark_session(_context: InitResourceContext) -> Iterator[Session]:
    """Create a local testing session and close it at resource teardown."""
    session = Session.builder.config("local_testing", True).create()
    try:
        yield session
    finally:
        session.close()


@io_manager(required_resource_keys={"snowpark_session"})
def snowpark_io_manager(context: InitResourceContext) -> SnowparkIOManager:
    """Use the same session that the assets receive from Dagster."""
    return SnowparkIOManager(context.resources.snowpark_session)


@resource(config_schema={"connection_name": StringSource})
def live_snowpark_session(context: InitResourceContext) -> Iterator[Session]:
    """Open a named Snowflake connection and close it at resource teardown."""
    session = Session.builder.config(
        "connection_name", context.resource_config["connection_name"]
    ).create()
    try:
        yield session
    finally:
        session.close()
