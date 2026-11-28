"""Run the demo using a named Snowflake connection in a scratch schema."""

import argparse

from dagster_snowpark_iomanager import live_snowpark_session
from examples.local_pipeline import demo_definitions, run_demo


defs = demo_definitions(
    live_snowpark_session.configured({"connection_name": {"env": "SNOWPARK_CONNECTION_NAME"}})
)


def main() -> None:
    """Connect with the named profile and materialize both demo tables."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("connection", help="Named profile in connections.toml")
    parser.add_argument(
        "--overwrite-demo-tables",
        action="store_true",
        required=True,
        help="Allow overwriting PEOPLE and SELECTED_PEOPLE in the profile's scratch schema",
    )
    args = parser.parse_args()

    run_demo(live_snowpark_session.configured({"connection_name": args.connection}))
    print("Validated PEOPLE and SELECTED_PEOPLE in Snowflake.")


if __name__ == "__main__":
    main()
