from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from dbt_common.dataclass_schema import ValidationError
from ydb import BadRequest, RetrySettings, Unavailable, retry_operation_sync

from dbt.adapters.ydb.connections import YDBConnectionManager, YDBCredentials


def load_credentials(profile):
    YDBCredentials.validate(profile)
    return YDBCredentials.from_dict(profile)


def open_connection(**profile):
    connection = SimpleNamespace(state="init", credentials=load_credentials(profile))
    with patch("dbt.adapters.ydb.connections.dbapi.connect"):
        return YDBConnectionManager.open(connection).handle


def test_no_retry_config_keeps_dbapi_defaults():
    handle = open_connection()
    handle.set_ydb_retry_settings.assert_not_called()
    handle.set_ydb_request_settings.assert_called_once()


@pytest.mark.parametrize("max_retries", [0, 15])
def test_retry_count_keeps_sdk_backoffs(max_retries):
    handle = open_connection(retry={"max_retries": max_retries})
    settings = handle.set_ydb_retry_settings.call_args.args[0]
    assert settings.max_retries == max_retries
    defaults = RetrySettings()
    assert vars(settings.fast_backoff) == vars(defaults.fast_backoff)
    assert vars(settings.slow_backoff) == vars(defaults.slow_backoff)
    assert not settings.idempotent


def test_independent_backoffs_keep_jitter_at_the_cap():
    handle = open_connection(
        retry={
            "fast_backoff": {"initial_delay": 0.25, "max_delay": 0.75},
            "slow_backoff": {"initial_delay": 2, "max_delay": 2},
        }
    )
    settings = handle.set_ydb_retry_settings.call_args.args[0]
    assert settings.max_retries == RetrySettings().max_retries
    with patch("ydb.retries.random.random", return_value=0.5):
        assert [settings.fast_backoff.calc_timeout(i) for i in range(4)] == [
            0.1875,
            0.375,
            0.5625,
            0.5625,
        ]
        assert settings.slow_backoff.calc_timeout(0) == 1.5
        assert settings.slow_backoff.calc_timeout(10) == 1.5


def test_sdk_retries_only_transient_errors():
    handle = open_connection(
        retry={"max_retries": 2, "fast_backoff": {"initial_delay": 1, "max_delay": 30}}
    )
    settings = handle.set_ydb_retry_settings.call_args.args[0]
    attempt = Mock(side_effect=[Unavailable("busy"), Unavailable("busy"), "ok"])
    with patch("ydb.retries.time.sleep") as sleep:
        assert retry_operation_sync(attempt, settings) == "ok"
        first, second = sleep.call_args_list
        assert 0.5 <= first.args[0] <= 1
        assert 1 <= second.args[0] <= 2

    attempt = Mock(side_effect=BadRequest("invalid query"))
    with pytest.raises(BadRequest):
        retry_operation_sync(attempt, settings)
    attempt.assert_called_once()


@pytest.mark.parametrize(
    "retry",
    [
        {"max_retries": -1},
        {"max_retries": True},
        {"max_retries": 1.5},
        {"fast_backoff": {"initial_delay": 0, "max_delay": 1}},
        {"slow_backoff": {"initial_delay": 2, "max_delay": 1}},
        {"fast_backoff": {"initial_delay": 1, "max_delay": float("inf")}},
        {"slow_backoff": {"initial_delay": 1}},
        {"retry_on_statuses": ["BAD_REQUEST"]},
    ],
)
def test_invalid_retry_profile(retry):
    with pytest.raises(ValidationError):
        load_credentials({"retry": retry})
