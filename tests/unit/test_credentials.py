import itertools
import random
import unittest

from dbt_common.exceptions import DbtRuntimeError
from dbt.adapters.glue.connections import GlueCredentials


def _take(poller, n):
    return list(itertools.islice(poller.delays, n))


class TestGlueCredentials(unittest.TestCase):
    def test_credentials(self) -> None:
        credentials = GlueCredentials(
            database="tests",
            schema="tests",
            role_arn="arn:aws:iam::123456789101:role/GlueInteractiveSessionRole",
            region="ap-northeast-1",
            workers=4,
            worker_type="G.2X",
        )
        assert credentials.schema == "tests"
        assert credentials.database is None
        assert credentials.glue_version == "5.0"    # default Glue version is 5.0
        assert credentials.custom_iceberg_catalog_namespace == "glue_catalog"

    def test_statement_poll_interval_validation(self) -> None:
        with self.assertRaises(DbtRuntimeError):
            GlueCredentials(
                statement_poll_interval=0,
            )

    def test_statement_poll_interval_accepts_float(self) -> None:
        credentials = GlueCredentials(
            statement_poll_interval=1.5,
        )
        assert credentials.statement_poll_interval == 1.5

    def test_statement_poll_strategy_defaults_to_fixed(self) -> None:
        strategy = GlueCredentials(statement_poll_interval=2.0).statement_poll_strategy()
        assert _take(strategy, 4) == [2.0] * 4

    def test_statement_poll_jitter_applies_to_fixed(self) -> None:
        random.seed(0)
        strategy = GlueCredentials(statement_poll_interval=10.0, statement_poll_jitter_ratio=0.2).statement_poll_strategy()
        delays = _take(strategy, 500)
        assert all(8.0 <= d <= 12.0 for d in delays)
        assert any(d < 10.0 for d in delays)
        assert any(d > 10.0 for d in delays)

    def test_statement_poll_jitter_ratio(self) -> None:
        random.seed(0)
        strategy = GlueCredentials(
            statement_poll_interval=10.0,
            statement_poll_jitter_ratio=0.5,
        ).statement_poll_strategy()
        delays = _take(strategy, 500)
        assert all(5.0 <= d <= 15.0 for d in delays)
        assert min(delays) < 8.0 and max(delays) > 12.0

    def test_statement_poll_no_jitter_by_default(self) -> None:
        strategy = GlueCredentials().statement_poll_strategy()
        assert _take(strategy, 3) == [1.0] * 3

    def test_statement_poll_jitter_ratio_validation(self) -> None:
        for ratio in (-0.1, 1.0):
            with self.assertRaises(DbtRuntimeError):
                GlueCredentials(statement_poll_jitter_ratio=ratio)

    def test_statement_poll_backoff_defaults(self) -> None:
        strategy = GlueCredentials(
            statement_poll_backoff=True,
            statement_poll_interval=2.0,
        ).statement_poll_strategy()
        assert _take(strategy, 6) == [2.0, 4.0, 8.0, 16.0, 30.0, 30.0]

    def test_statement_poll_backoff_custom_values(self) -> None:
        strategy = GlueCredentials(
            statement_poll_backoff=True,
            statement_poll_max_interval=10.0,
            statement_poll_backoff_factor=1.5,
        ).statement_poll_strategy()
        assert _take(strategy, 7) == [1.0, 1.5, 2.25, 3.375, 5.0625, 7.59375, 10.0]

    def test_statement_poll_backoff_max_equal_to_interval(self) -> None:
        strategy = GlueCredentials(
            statement_poll_backoff=True,
            statement_poll_interval=5.0,
            statement_poll_max_interval=5.0,
        ).statement_poll_strategy()
        assert _take(strategy, 3) == [5.0] * 3

    def test_statement_poll_backoff_does_not_overflow_on_long_statements(self) -> None:
        strategy = GlueCredentials(statement_poll_backoff=True).statement_poll_strategy()
        assert _take(strategy, 5000)[-1] == 30.0

    def test_statement_poll_backoff_jitter_applies_around_each_base_delay(self) -> None:
        random.seed(0)
        bases = _take(GlueCredentials(statement_poll_backoff=True).statement_poll_strategy(), 10)
        jittered = _take(
            GlueCredentials(statement_poll_backoff=True, statement_poll_jitter_ratio=0.2).statement_poll_strategy(), 10
        )
        for base, delay in zip(bases, jittered):
            assert base * 0.8 <= delay <= base * 1.2

    def test_statement_poll_backoff_restarts_on_each_iteration(self) -> None:
        strategy = GlueCredentials(statement_poll_backoff=True).statement_poll_strategy()
        _take(strategy, 5)
        assert _take(strategy, 3) == [1.0, 2.0, 4.0]

    def test_statement_poll_backoff_options_ignored_without_backoff(self) -> None:
        strategy = GlueCredentials(
            statement_poll_max_interval=10.0,
            statement_poll_backoff_factor=1.5,
        ).statement_poll_strategy()
        assert _take(strategy, 3) == [1.0] * 3

    def test_statement_poll_max_interval_validation(self) -> None:
        with self.assertRaises(DbtRuntimeError):
            GlueCredentials(
                statement_poll_backoff=True,
                statement_poll_interval=5.0,
                statement_poll_max_interval=4.0,
            )

    def test_statement_poll_backoff_factor_validation(self) -> None:
        with self.assertRaises(DbtRuntimeError):
            GlueCredentials(
                statement_poll_backoff=True,
                statement_poll_backoff_factor=1.0,
            )

    def test_boto_retry_max_attempts_validation(self) -> None:
        with self.assertRaises(DbtRuntimeError):
            GlueCredentials(
                boto_retry_max_attempts=0,
            )
