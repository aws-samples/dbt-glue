import unittest
from unittest import mock

import boto3
from moto import mock_aws

from dbt.adapters.glue.credentials import GlueCredentials
from dbt.adapters.glue.gluedbapi.connection import GlueConnection


class TestGlueConnection(unittest.TestCase):
    @mock_aws
    def test_connection_state_is_none_for_not_found_session_id(self) -> None:
        connection = GlueConnection(GlueCredentials())
        connection._client = boto3.client("glue", region_name="us-east-1")
        connection._session = {"Session": {"Id": "mock-session-id"}}
        assert connection.state is None

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.get_session_waiter")
    @mock.patch("dbt.adapters.glue.gluedbapi.connection.boto3")
    def test_client_uses_credentials_retry_settings(self, mock_boto3, mock_waiter) -> None:
        mock_waiter.return_value = mock.Mock()
        mock_session = mock_boto3.session.Session.return_value
        mock_client = mock_session.client.return_value

        credentials = GlueCredentials(
            boto_retry_mode="standard",
            boto_retry_max_attempts=4,
        )

        connection = GlueConnection(credentials)
        client = connection.client

        assert client is mock_client
        assert mock_session.client.call_count == 1

        _, kwargs = mock_session.client.call_args
        retries = kwargs["config"].retries
        assert retries["max_attempts"] == 4
        assert retries["mode"] == "standard"

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.get_session_waiter")
    @mock.patch("dbt.adapters.glue.gluedbapi.connection.boto3")
    def test_create_session_with_packages(self, mock_boto3, mock_waiter) -> None:
        mock_waiter.return_value = mock.Mock()
        mock_session = mock_boto3.session.Session.return_value
        mock_client = mock_session.client.return_value

        credentials = GlueCredentials(
            role_arn="arn:aws:iam::123456789012:role/GlueRole",
            region="us-east-1",
            workers=2,
            worker_type="G.1X",
            schema="test_schema",
            packages=["validoopsie", "asciimatics"],
        )

        connection = GlueConnection(credentials)
        connection._create_session("test-session-id")

        mock_client.create_session.assert_called_once()
        call_kwargs = mock_client.create_session.call_args[1]

        default_args = call_kwargs["DefaultArguments"]
        assert "--additional-python-modules" in default_args
        assert default_args["--additional-python-modules"] == "validoopsie,asciimatics"

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.get_session_waiter")
    @mock.patch("dbt.adapters.glue.gluedbapi.connection.boto3")
    def test_create_session_without_packages(self, mock_boto3, mock_waiter) -> None:
        mock_waiter.return_value = mock.Mock()
        mock_session = mock_boto3.session.Session.return_value
        mock_client = mock_session.client.return_value

        credentials = GlueCredentials(
            role_arn="arn:aws:iam::123456789012:role/GlueRole",
            region="us-east-1",
            workers=2,
            worker_type="G.1X",
            schema="test_schema",
        )

        connection = GlueConnection(credentials)
        connection._create_session("test-session-id")

        call_kwargs = mock_client.create_session.call_args[1]
        default_args = call_kwargs["DefaultArguments"]
        assert "--additional-python-modules" not in default_args

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.get_session_waiter")
    @mock.patch("dbt.adapters.glue.gluedbapi.connection.boto3")
    def test_create_session_with_default_arguments_dict_and_list_values(
        self, mock_boto3, mock_waiter
    ) -> None:
        """Test that default_arguments as a dict with list values joins them into comma-separated strings."""
        mock_waiter.return_value = mock.Mock()
        mock_session = mock_boto3.session.Session.return_value
        mock_client = mock_session.client.return_value

        credentials = GlueCredentials(
            role_arn="arn:aws:iam::123456789012:role/GlueRole",
            region="us-east-1",
            workers=2,
            worker_type="G.1X",
            schema="test_schema",
            default_arguments="--enable-metrics: true, --additional-python-modules:numpy,pandas,scikit-learn",
        )

        connection = GlueConnection(credentials)
        connection._create_session("test-session-id")

        mock_client.create_session.assert_called_once()
        call_kwargs = mock_client.create_session.call_args[1]
        default_args = call_kwargs["DefaultArguments"]

        assert default_args["--enable-metrics"] == "true"
        assert "--additional-python-modules" in default_args
        assert default_args["--additional-python-modules"] == "numpy,pandas,scikit-learn"

    def _create_session_kwargs(self, **credential_overrides):
        with mock.patch("dbt.adapters.glue.gluedbapi.connection.get_session_waiter"), mock.patch(
            "dbt.adapters.glue.gluedbapi.connection.boto3"
        ) as mock_boto3:
            credentials = GlueCredentials(
                role_arn="arn:aws:iam::123456789012:role/GlueRole",
                region="us-east-1",
                workers=2,
                worker_type="G.1X",
                schema="test_schema",
                **credential_overrides,
            )
            GlueConnection(credentials)._create_session("test-session-id")
            return mock_boto3.session.Session.return_value.client.return_value.create_session.call_args[
                1
            ]

    def test_default_arguments_readme_equals_format(self) -> None:
        kwargs = self._create_session_kwargs(
            default_arguments="--enable-metrics=true, --enable-continuous-cloudwatch-log=true, "
            "--spark-event-logs-path=s3://bucket-to-write-sparkui-logs/dbt/"
        )
        args = kwargs["DefaultArguments"]
        assert args["--enable-metrics"] == "true"
        assert args["--enable-continuous-cloudwatch-log"] == "true"
        assert args["--spark-event-logs-path"] == "s3://bucket-to-write-sparkui-logs/dbt/"

    def test_default_arguments_value_containing_equals_and_commas(self) -> None:
        kwargs = self._create_session_kwargs(
            default_arguments="--conf=spark.sql.shuffle.partitions=10,--additional-python-modules=numpy,pandas,"
        )
        args = kwargs["DefaultArguments"]
        assert args["--conf"] == "spark.sql.shuffle.partitions=10"
        assert args["--additional-python-modules"] == "numpy,pandas"

    def test_tags_readme_format(self) -> None:
        kwargs = self._create_session_kwargs(tags="KeyName1=Value1,KeyName2=Value2")
        assert kwargs["Tags"] == {"KeyName1": "Value1", "KeyName2": "Value2"}

    def test_invalid_tag_raises(self) -> None:
        with self.assertRaises(ValueError):
            GlueConnection(GlueCredentials())._parse_tags("KeyName1")

    def test_empty_packages_do_not_set_additional_python_modules(self) -> None:
        for packages in ([], [""], ["  "]):
            kwargs = self._create_session_kwargs(packages=packages)
            assert "--additional-python-modules" not in kwargs["DefaultArguments"], packages

    def test_packages_set_additional_python_modules(self) -> None:
        kwargs = self._create_session_kwargs(packages=["numpy", " pandas==2.2.0 "])
        assert kwargs["DefaultArguments"]["--additional-python-modules"] == "numpy,pandas==2.2.0"

    def test_packages_merge_with_default_arguments(self) -> None:
        kwargs = self._create_session_kwargs(
            default_arguments="--additional-python-modules=numpy,pandas==2.1.0,--enable-metrics=true",
            packages=["pandas==2.2.0", "scikit-learn"],
        )
        args = kwargs["DefaultArguments"]
        # pandas pin from `packages` replaces the one from default_arguments
        assert args["--additional-python-modules"] == "numpy,pandas==2.2.0,scikit-learn"
        assert args["--enable-metrics"] == "true"

    def test_packages_override_default_arguments(self) -> None:
        kwargs = self._create_session_kwargs(
            default_arguments="--additional-python-modules=numpy,pandas==2.1.0",
            packages=["scikit-learn"],
            packages_strategy="override",
        )
        assert kwargs["DefaultArguments"]["--additional-python-modules"] == "scikit-learn"

    def test_override_with_no_packages_keeps_default_arguments(self) -> None:
        kwargs = self._create_session_kwargs(
            default_arguments="--additional-python-modules=numpy",
            packages=[],
            packages_strategy="override",
        )
        assert kwargs["DefaultArguments"]["--additional-python-modules"] == "numpy"

    def test_resolve_python_modules_normalizes_names_and_dedupes(self) -> None:
        resolved = GlueConnection._resolve_python_modules(
            "Scikit_Learn>=1.0,numpy,numpy", ["scikit-learn==1.5.0", "numpy"], "merge"
        )
        assert resolved == "scikit-learn==1.5.0,numpy"

    def test_invalid_packages_strategy_rejected(self) -> None:
        from dbt_common.exceptions import DbtRuntimeError

        with self.assertRaises(DbtRuntimeError):
            GlueCredentials(packages_strategy="replace")

    def test_render_sqlproxy_injects_retry_config(self) -> None:
        credentials = GlueCredentials(
            boto_retry_mode="standard",
            boto_retry_max_attempts=7,
        )
        connection = GlueConnection(credentials)

        rendered = connection._render_sqlproxy()

        assert "${BOTO_PREAMBLE}" not in rendered
        assert "${BOTO_RETRIES}" not in rendered
        assert "Config(retries={'max_attempts': 7, 'mode': 'standard'})" in rendered
        assert "boto3.client('glue', config=BOTO_CONFIG)" in rendered
        assert "boto3.client('s3', config=BOTO_CONFIG)" in rendered
        compile(rendered, "<sqlproxy>", "exec")

    def test_render_sqlproxy_omits_unset_retry_mode(self) -> None:
        credentials = GlueCredentials(
            boto_retry_mode=None,
            boto_retry_max_attempts=10,
        )
        connection = GlueConnection(credentials)

        rendered = connection._render_sqlproxy()

        assert "Config(retries={'max_attempts': 10})" in rendered
        compile(rendered, "<sqlproxy>", "exec")

    def _exec_preamble(self, credentials, glue_client, namespace=None):
        """Execs the rendered preamble with a stubbed boto3. Pass a `namespace` to
        re-send it into a session that already ran it, as cursor() does per query."""
        connection = GlueConnection(credentials)
        code = connection._render_boto_preamble()

        def fake_client(service, **kwargs):
            return glue_client if service == "glue" else mock.Mock()

        if namespace is None:
            namespace = {
                "boto3": mock.Mock(client=mock.Mock(side_effect=fake_client)),
                "Config": mock.Mock(),
                "session_id": "mock-session-id",
            }
        exec(compile(code, "<preamble>", "exec"), namespace)
        return namespace

    def test_retry_mode_cannot_inject_code_into_the_session(self) -> None:
        """The retry options are interpolated into code executed inside the session."""
        malicious = "standard'}) ; raise AssertionError('injected')  #"
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {"Session": {}}

        namespace = self._exec_preamble(GlueCredentials(boto_retry_mode=malicious), glue_client)

        namespace["Config"].assert_called_once_with(
            retries={"max_attempts": 10, "mode": malicious}
        )

    def test_in_session_security_config_lookup_is_cached(self) -> None:
        """GetSession/GetSecurityConfiguration must not run per query: doing so is
        what exhausted the rate limit and surfaced as ThrottlingException."""
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {
            "Session": {"SecurityConfiguration": "my-sec-config"}
        }
        glue_client.get_security_configuration.return_value = {
            "SecurityConfiguration": {
                "EncryptionConfiguration": {"S3Encryption": [{"S3EncryptionMode": "SSE-S3"}]}
            }
        }

        namespace = self._exec_preamble(GlueCredentials(), glue_client)

        results = [namespace["_get_upload_extra_args"]() for _ in range(5)]

        assert glue_client.get_session.call_count == 1
        assert glue_client.get_security_configuration.call_count == 1
        assert all(r == {"ServerSideEncryption": "AES256"} for r in results)

    def test_in_session_cache_survives_session_re_init(self) -> None:
        """cursor() re-sends SQLPROXY before every query into the same interpreter, so
        resetting the sentinels there would leave GetSession running once per query."""
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {
            "Session": {"SecurityConfiguration": "my-sec-config"}
        }
        glue_client.get_security_configuration.return_value = {
            "SecurityConfiguration": {
                "EncryptionConfiguration": {"S3Encryption": [{"S3EncryptionMode": "SSE-S3"}]}
            }
        }

        credentials = GlueCredentials()
        namespace = None
        results = []
        for _ in range(5):  # each iteration is one cursor(): re-init, then query
            namespace = self._exec_preamble(credentials, glue_client, namespace)
            results.append(namespace["_get_upload_extra_args"]())

        assert glue_client.get_session.call_count == 1
        assert glue_client.get_security_configuration.call_count == 1
        assert all(r == {"ServerSideEncryption": "AES256"} for r in results)

    def test_in_session_clients_are_cached(self) -> None:
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {"Session": {}}

        namespace = self._exec_preamble(GlueCredentials(), glue_client)

        assert namespace["_get_glue_client"]() is namespace["_get_glue_client"]()
        assert namespace["_get_s3_client"]() is namespace["_get_s3_client"]()

    def test_in_session_extra_args_cache_is_not_mutable_by_callers(self) -> None:
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {"Session": {}}

        namespace = self._exec_preamble(GlueCredentials(), glue_client)

        first = namespace["_get_upload_extra_args"]()
        first["ServerSideEncryption"] = "tampered"

        assert namespace["_get_upload_extra_args"]() == {}

    def test_in_session_sse_kms_encryption_args(self) -> None:
        glue_client = mock.Mock()
        glue_client.get_session.return_value = {
            "Session": {"SecurityConfiguration": "my-sec-config"}
        }
        glue_client.get_security_configuration.return_value = {
            "SecurityConfiguration": {
                "EncryptionConfiguration": {
                    "S3Encryption": [
                        {
                            "S3EncryptionMode": "SSE-KMS",
                            "KmsKeyArn": "arn:aws:kms:us-east-1:123456789012:key/abc-123",
                        }
                    ]
                }
            }
        }

        namespace = self._exec_preamble(GlueCredentials(), glue_client)

        assert namespace["_get_upload_extra_args"]() == {
            "ServerSideEncryption": "aws:kms",
            "SSEKMSKeyId": "abc-123",
        }

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.GlueStatement")
    def test_init_session_runs_use_schema_by_default(self, mock_statement) -> None:
        """By default the `use <schema>` statement is executed at session init."""
        mock_statement.return_value.execute.return_value = None

        connection = GlueConnection(GlueCredentials(schema="my_schema"))
        connection._client = mock.Mock()
        connection._session = {"Session": {"Id": "mock-session-id"}}

        connection._init_session()

        codes = [kwargs.get("code", "") for _, kwargs in mock_statement.call_args_list]
        assert any("spark.sql('use my_schema')" in c for c in codes), codes
        # Both the SQLPROXY preamble and the `use` statement run.
        assert mock_statement.call_count == 2

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.GlueStatement")
    def test_init_session_skips_use_schema_when_configured(self, mock_statement) -> None:
        """With skip_use_schema=True the `use <schema>` statement is not executed.

        The profile schema is a placeholder resolved per-model, so running
        `use <placeholder>` would fail with SCHEMA_NOT_FOUND on every init."""
        mock_statement.return_value.execute.return_value = None

        connection = GlueConnection(
            GlueCredentials(
                schema="glue_database_to_be_defined_at_model_level",
                skip_use_schema=True,
            )
        )
        connection._client = mock.Mock()
        connection._session = {"Session": {"Id": "mock-session-id"}}

        connection._init_session()

        codes = [kwargs.get("code", "") for _, kwargs in mock_statement.call_args_list]
        assert not any(
            "use glue_database_to_be_defined_at_model_level" in c for c in codes
        ), codes
        # The SQLPROXY preamble still runs — only the `use` statement is skipped.
        assert mock_statement.call_count == 1

    @mock.patch("dbt.adapters.glue.gluedbapi.connection.GlueStatement")
    def test_schema_is_still_required_when_skip_use_schema(self, mock_statement) -> None:
        """`schema` remains required even with skip_use_schema=True: the required
        check runs before the skip gate, so a missing schema must still raise.
        This pins the ordering so a future refactor cannot silently drop it."""
        mock_statement.return_value.execute.return_value = None

        connection = GlueConnection(GlueCredentials(schema=None, skip_use_schema=True))
        connection._client = mock.Mock()
        connection._session = {"Session": {"Id": "mock-session-id"}}

        with self.assertRaises(ValueError):
            connection._init_session()
