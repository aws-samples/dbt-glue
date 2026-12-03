from unittest import mock

import pytest

from dbt.adapters.glue import connections as glue_connections
from dbt.adapters.glue.connections import GlueConnectionManager, SINGLE_SESSION_KEY


def _node(unique_id, meta):
    return {"unique_id": unique_id, "meta": meta}


NODES = [
    _node("model.p.a", {"group_session_id": "forecast_chain", "workers": 11}),
    _node("model.p.b", {"group_session_id": "forecast_side", "glue_session_reuse": True}),
    _node("model.p.c", {"workers": 5}),
    _node("model.p.d", {}),
    None,
]


def _open_all(monkeypatch, nodes):
    created = []

    def fake_glue_connection(**kwargs):
        created.append(kwargs)
        return mock.MagicMock(name=f"session-{len(created)}")

    monkeypatch.setattr(GlueConnectionManager, "GLUE_CONNECTIONS_BY_KEY", {})
    monkeypatch.setattr(glue_connections, "GlueConnection", fake_glue_connection)
    handles = []
    for node in nodes:
        monkeypatch.setattr(glue_connections, "get_node_info", lambda node=node: node)
        connection = mock.MagicMock(state="init", credentials=mock.MagicMock())
        connection.credentials.__deepcopy__ = lambda memo, c=connection.credentials: c
        connection.credentials._connection_keys.return_value = [
            "workers",
            "glue_session_reuse",
            "group_session_id",
        ]
        connection.credentials.enable_session_per_model = False
        handles.append(GlueConnectionManager.open(connection).handle)
    return created, handles


@pytest.mark.parametrize("value", ["true", "TRUE", "1", "yes"])
def test_single_session_shares_one_connection(monkeypatch, value):
    monkeypatch.setenv("DBT_GLUE_SINGLE_SESSION", value)
    created, handles = _open_all(monkeypatch, NODES)

    assert len(created) == 1
    assert "session_id_suffix" not in created[0]
    assert all(h is handles[0] for h in handles)
    assert list(GlueConnectionManager.GLUE_CONNECTIONS_BY_KEY) == [SINGLE_SESSION_KEY]


@pytest.mark.parametrize("value", [None, "", "false", "0"])
def test_without_flag_meta_still_splits_sessions(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("DBT_GLUE_SINGLE_SESSION", raising=False)
    else:
        monkeypatch.setenv("DBT_GLUE_SINGLE_SESSION", value)
    created, _ = _open_all(monkeypatch, NODES)

    suffixes = {c.get("session_id_suffix") for c in created}
    assert {"forecast_chain", "forecast_side", "model.p.c"} <= suffixes
    assert len(created) > 1
