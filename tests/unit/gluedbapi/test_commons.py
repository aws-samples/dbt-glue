import unittest
from unittest import mock

from dbt.adapters.glue.credentials import GlueCredentials
from dbt.adapters.glue.gluedbapi.commons import GlueStatement


class TestGlueStatementPolling(unittest.TestCase):
    def _client(self, states):
        client = mock.Mock()
        client.run_statement.return_value = {"Id": 7}
        client.get_statement.side_effect = [
            {"Statement": {"State": s}} for s in states
        ]
        return client

    @mock.patch("time.sleep")
    def test_polls_until_terminal_state_with_backoff_delays(self, mock_sleep) -> None:
        client = self._client(["WAITING", "RUNNING", "RUNNING", "AVAILABLE"])
        statement = GlueStatement(
            client=client,
            session_id="s",
            code="x",
            poll_strategy=GlueCredentials(statement_poll_backoff=True).statement_poll_strategy(),
        )

        response = statement.execute()

        assert response["Statement"]["State"] == "AVAILABLE"
        assert client.get_statement.call_count == 4
        assert [c.args[0] for c in mock_sleep.call_args_list] == [1.0, 2.0, 4.0]

    @mock.patch("time.sleep")
    def test_first_poll_is_immediate(self, mock_sleep) -> None:
        client = self._client(["AVAILABLE"])
        statement = GlueStatement(client=client, session_id="s", code="x")

        statement.execute()

        mock_sleep.assert_not_called()

    @mock.patch("time.sleep")
    def test_poll_interval_is_used_when_no_strategy_given(self, mock_sleep) -> None:
        client = self._client(["RUNNING", "RUNNING", "ERROR"])
        statement = GlueStatement(client=client, session_id="s", code="x", poll_interval=3.0)

        response = statement.execute()

        assert response["Statement"]["State"] == "ERROR"
        assert [c.args[0] for c in mock_sleep.call_args_list] == [3.0, 3.0]

    @mock.patch("time.sleep")
    def test_poll_strategy_takes_precedence_over_poll_interval(self, mock_sleep) -> None:
        client = self._client(["RUNNING", "RUNNING", "AVAILABLE"])
        statement = GlueStatement(
            client=client,
            session_id="s",
            code="x",
            poll_interval=3.0,
            poll_strategy=GlueCredentials(statement_poll_interval=5.0).statement_poll_strategy(),
        )

        statement.execute()

        assert [c.args[0] for c in mock_sleep.call_args_list] == [5.0, 5.0]
