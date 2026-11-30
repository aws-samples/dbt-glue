import pytest
from unittest import mock

from dbt.adapters.glue.python_submissions import GluePythonJobHelper, PythonSessionConfig
from dbt.adapters.glue.credentials import GlueCredentials


@pytest.fixture
def mock_credentials():
    return GlueCredentials(
        role_arn="arn:aws:iam::123456789012:role/GlueServiceRole",
        region="us-east-1",
        workers=2,
        worker_type="G.1X",
        schema="test_schema",
        session_provisioning_timeout_in_seconds=120,
        location="s3://test-bucket/test-location",
    )


@pytest.fixture
def mock_parsed_model():
    return {"alias": "test_model", "schema": "test_schema", "config": {"timeout": 3600}}


def test_glue_python_job_helper_init(mock_credentials, mock_parsed_model):
    helper = GluePythonJobHelper(mock_parsed_model, mock_credentials)

    assert helper.credentials == mock_credentials
    assert helper.identifier == "test_model"
    assert helper.schema == "test_schema"
    assert helper.timeout == 3600
    assert helper.polling_interval == 10


@mock.patch("dbt.adapters.glue.gluedbapi.connection.GlueConnection")
def test_glue_python_job_helper_submit(
    mock_glue_connection_class, mock_credentials, mock_parsed_model
):
    # Setup mock GlueConnection instance
    mock_connection = mock.MagicMock()
    mock_glue_connection_class.return_value = mock_connection

    # Setup mock cursor
    mock_cursor = mock.MagicMock()
    mock_connection.cursor.return_value = mock_cursor

    # Setup mock client and session_id
    mock_glue_client = mock.MagicMock()
    mock_connection.client = mock_glue_client
    mock_connection.session_id = "test-session-id"

    # Mock statement execution
    mock_glue_client.run_statement.return_value = {"Id": "test-statement-id"}

    # Mock statement completion
    mock_glue_client.get_statement.return_value = {
        "Statement": {"State": "AVAILABLE", "Output": {"Status": "ok"}}
    }

    # Create helper and submit code
    helper = GluePythonJobHelper(mock_parsed_model, mock_credentials)
    helper.submit("print('Hello, World!')")

    # Verify GlueConnection was created with correct credentials
    mock_glue_connection_class.assert_called_once_with(mock_credentials)

    # Verify cursor was called to establish connection
    mock_connection.cursor.assert_called_once()

    # Verify statement was executed
    mock_glue_client.run_statement.assert_called_once()
    run_statement_args = mock_glue_client.run_statement.call_args[1]
    assert run_statement_args["SessionId"] == "test-session-id"
    assert "print('Hello, World!')" in run_statement_args["Code"]


@mock.patch("dbt.adapters.glue.gluedbapi.connection.GlueConnection")
def test_glue_python_job_helper_with_packages(mock_glue_connection_class, mock_credentials):
    """Test that packages parameter is properly handled"""
    # Setup mock GlueConnection instance
    mock_connection = mock.MagicMock()
    mock_glue_connection_class.return_value = mock_connection

    # Setup mock cursor
    mock_cursor = mock.MagicMock()
    mock_connection.cursor.return_value = mock_cursor

    # Setup mock client and session_id
    mock_glue_client = mock.MagicMock()
    mock_connection.client = mock_glue_client
    mock_connection.session_id = "test-session-id"

    # Mock statement execution
    mock_glue_client.run_statement.return_value = {"Id": "test-statement-id"}

    # Mock statement completion
    mock_glue_client.get_statement.return_value = {
        "Statement": {"State": "AVAILABLE", "Output": {"Status": "ok"}}
    }

    # Create parsed model with packages
    parsed_model_with_packages = {
        "alias": "test_model",
        "schema": "test_schema",
        "config": {"timeout": 3600, "packages": ["numpy", "pandas", "scikit-learn"]},
    }

    # Create helper and submit code
    helper = GluePythonJobHelper(parsed_model_with_packages, mock_credentials)
    helper.submit("import numpy as np; print('Hello with packages!')")

    # GlueConnection gets a copy of the credentials with the model's packages;
    # the shared adapter credentials stay untouched
    mock_glue_connection_class.assert_called_once()
    (used_credentials,), _ = mock_glue_connection_class.call_args
    assert used_credentials.packages == ["numpy", "pandas", "scikit-learn"]
    assert mock_credentials.packages is None

    # Verify cursor was called to establish connection
    mock_connection.cursor.assert_called_once()

    # Verify statement was executed
    mock_glue_client.run_statement.assert_called_once()
    run_statement_args = mock_glue_client.run_statement.call_args[1]
    assert run_statement_args["SessionId"] == "test-session-id"
    assert "import numpy as np; print('Hello with packages!')" in run_statement_args["Code"]

    # Verify packages were extracted correctly
    assert helper.credentials.packages == ["numpy", "pandas", "scikit-learn"]


def test_glue_python_job_helper_packages_extraction(mock_credentials):
    """Test that packages are properly extracted from model config"""
    # Test with packages
    parsed_model_with_packages = {
        "alias": "test_model",
        "schema": "test_schema",
        "config": {"packages": ["numpy", "pandas"]},
    }

    helper = GluePythonJobHelper(parsed_model_with_packages, mock_credentials)
    assert helper.credentials.packages == ["numpy", "pandas"]


def test_glue_python_job_helper_packages_extraction(mock_credentials):
    """Test that packages are properly extracted from model config"""
    # Test without packages
    parsed_model_without_packages = {"alias": "test_model", "schema": "test_schema", "config": {}}
    helper = GluePythonJobHelper(parsed_model_without_packages, mock_credentials)
    assert helper.credentials.packages == None


def _real_dbt_config(**overrides):
    """Shape of parsed_model["config"] as produced by dbt parse (trimmed)."""
    config = {
        "enabled": True,
        "alias": None,
        "schema": None,
        "database": None,
        "tags": [],
        "meta": {},
        "materialized": "python_model",
        "persist_docs": {},
        "post-hook": [],
        "pre-hook": [],
        "quoting": {},
        "column_types": {},
        "on_schema_change": "ignore",
        "grants": {},
        "packages": [],
        "docs": {"show": True, "node_color": None},
        "contract": {"enforced": False, "alias_types": True},
        "access": "protected",
        "file_format": "iceberg",
    }
    config.update(overrides)
    return config


def test_dbt_defaults_do_not_touch_credentials(mock_credentials):
    model = {
        "alias": "m",
        "schema": "s",
        "config": _real_dbt_config(tags=["nightly"], schema="staging"),
    }
    helper = GluePythonJobHelper(model, mock_credentials)

    assert helper.credentials.tags is None
    assert helper.credentials.schema == "test_schema"
    assert helper.credentials.packages is None


def test_session_overrides_applied_without_mutating_shared_credentials(mock_credentials):
    model = {
        "alias": "m",
        "schema": "s",
        "config": _real_dbt_config(packages=["pandas==2.2.0"], worker_type="G.2X", workers=5),
    }
    helper = GluePythonJobHelper(model, mock_credentials)

    assert helper.credentials.packages == ["pandas==2.2.0"]
    assert helper.credentials.worker_type == "G.2X"
    assert helper.credentials.workers == 5
    # shared adapter credentials untouched
    assert mock_credentials.packages is None
    assert mock_credentials.worker_type == "G.1X"
    assert mock_credentials.workers == 2


def test_packages_string_is_split():
    cfg = PythonSessionConfig.from_model_config({"packages": "pandas==2.2.0, numpy"})
    assert cfg.packages == ["pandas==2.2.0", "numpy"]


def test_model_can_set_packages_strategy(mock_credentials):
    model = {
        "alias": "m",
        "schema": "s",
        "config": _real_dbt_config(packages=["numpy"], packages_strategy="override"),
    }
    helper = GluePythonJobHelper(model, mock_credentials)

    assert helper.credentials.packages_strategy == "override"
    assert mock_credentials.packages_strategy == "merge"


def test_model_with_invalid_packages_strategy_fails(mock_credentials):
    from dbt_common.exceptions import DbtRuntimeError

    model = {"alias": "m", "schema": "s", "config": _real_dbt_config(packages_strategy="nope")}
    with pytest.raises(DbtRuntimeError):
        GluePythonJobHelper(model, mock_credentials)
