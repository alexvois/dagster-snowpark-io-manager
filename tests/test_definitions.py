from unittest.mock import patch

import pytest
from dagster import AssetKey, Definitions, in_process_executor
from snowflake.snowpark import Session

from examples.live_pipeline import defs as live_defs
from examples.local_pipeline import defs as local_defs


@pytest.mark.parametrize("defs", [local_defs, live_defs], ids=["local", "live"])
def test_definitions_load_without_connecting(
    defs: Definitions, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SNOWPARK_CONNECTION_NAME", raising=False)
    with patch.object(type(Session.builder), "create") as create_session:
        Definitions.validate_loadable(defs)
        job = defs.resolve_implicit_global_asset_job_def()
        assert job.executor_def is in_process_executor
        assert defs.get_assets_def("selected_people").asset_deps == {
            AssetKey("selected_people"): {AssetKey("people")}
        }
        create_session.assert_not_called()
