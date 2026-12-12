import math
import random

from dataclasses import dataclass
from typing import Optional, List
from dbt.adapters.contracts.connection import Credentials
from dbt_common.exceptions import DbtRuntimeError
from waiter import wait


@dataclass
class GlueCredentials(Credentials):
    """Required connections for a Glue connection"""

    role_arn: Optional[str] = None  # type: ignore
    region: Optional[str] = None  # type: ignore
    workers: Optional[int] = None  # type: ignore
    worker_type: Optional[str] = None  # type: ignore
    session_provisioning_timeout_in_seconds: int = 120
    location: Optional[str] = None
    extra_jars: Optional[str] = None
    idle_timeout: int = 10
    query_timeout_in_minutes: int = 300
    glue_version: Optional[str] = "5.0"
    security_configuration: Optional[str] = None
    connections: Optional[str] = None
    conf: Optional[str] = None
    extra_py_files: Optional[str] = None
    delta_athena_prefix: Optional[str] = None
    tags: Optional[str] = None
    database: Optional[str] = None  # type: ignore
    schema: Optional[str] = None  # type: ignore
    temp_schema: Optional[str] = None
    seed_format: Optional[str] = "parquet"
    seed_mode: Optional[str] = "overwrite"
    default_arguments: Optional[str] = None
    iceberg_glue_commit_lock_table: Optional[str] = "myGlueLockTable"
    use_interactive_session_role_for_api_calls: Optional[bool] = False
    lf_tags: Optional[str] = None
    glue_session_id: Optional[str] = None
    glue_session_reuse: Optional[bool] = False
    datalake_formats: Optional[str] = None
    enable_session_per_model: Optional[bool] = False
    group_session_id: Optional[str] = None
    use_arrow: Optional[bool] = False
    custom_iceberg_catalog_namespace: Optional[str] = "glue_catalog"
    enable_spark_seed_casting: Optional[bool] = False
    statement_poll_interval: float = 1.0
    statement_poll_jitter_ratio: float = 0.0
    statement_poll_backoff: bool = False
    statement_poll_max_interval: float = 30.0
    statement_poll_backoff_factor: float = 2.0
    boto_retry_mode: Optional[str] = "adaptive"
    boto_retry_max_attempts: int = 10
    root_location: bool = False
    skip_use_schema: bool = False
    # Python model specific fields
    packages: Optional[List[str]] = None

    @property
    def type(self):
        return "glue"

    @property
    def unique_field(self):
        return "glue"

    @classmethod
    def __pre_deserialize__(cls, data):
        data = super().__pre_deserialize__(data)
        if "database" not in data:
            data["database"] = None
        # Convert packages from string to list if provided as comma-separated string
        if "packages" in data and isinstance(data["packages"], str):
            data["packages"] = [pkg.strip() for pkg in data["packages"].split(",")]
        return data

    def __post_init__(self):
        # spark classifies database and schema as the same thing
        if self.database is not None and self.database != self.schema:
            raise DbtRuntimeError(
                f"    schema: {self.schema} \n"
                f"    database: {self.database} \n"
                f"On Spark, database must be omitted or have the same value as"
                f" schema."
            )
        self.database = None
        if self.statement_poll_interval < 1:
            raise DbtRuntimeError("statement_poll_interval must be greater than or equal to 1")
        if self.statement_poll_backoff:
            if self.statement_poll_max_interval < self.statement_poll_interval:
                raise DbtRuntimeError(
                    "statement_poll_max_interval must be greater than or equal to statement_poll_interval"
                )
            if self.statement_poll_backoff_factor <= 1:
                raise DbtRuntimeError("statement_poll_backoff_factor must be greater than 1")
        if not 0 <= self.statement_poll_jitter_ratio < 1:
            raise DbtRuntimeError("statement_poll_jitter_ratio must be greater than or equal to 0 and less than 1")
        if self.boto_retry_max_attempts <= 0:
            raise DbtRuntimeError("boto_retry_max_attempts must be greater than 0")

    def statement_poll_strategy(self):
        """Returns a fresh polling strategy for a Glue statement."""
        if self.statement_poll_backoff:
            factor = self.statement_poll_backoff_factor
            last_step = math.ceil(math.log(self.statement_poll_max_interval / self.statement_poll_interval, factor))
            poller = wait.count().map(lambda n: min(self.statement_poll_max_interval, self.statement_poll_interval * factor ** min(n, last_step)))
        else:
            poller = wait.count().map(lambda n: self.statement_poll_interval)

        if self.statement_poll_jitter_ratio:
            ratio = self.statement_poll_jitter_ratio
            poller = poller.map(lambda interval: interval * (1 + random.uniform(-ratio, ratio)))

        return poller

    def _connection_keys(self):
        """ Keys to show when debugging """
        return [
            'role_arn',
            'region',
            'workers',
            'worker_type',
            'session_provisioning_timeout_in_seconds',
            'schema',
            'temp_schema',
            'location',
            'extra_jars',
            'idle_timeout',
            'query_timeout_in_minutes',
            'glue_version',
            'security_configuration',
            'connections',
            'conf',
            'extra_py_files',
            'delta_athena_prefix',
            'tags',
            'seed_format',
            'seed_mode',
            'default_arguments',
            'iceberg_glue_commit_lock_table',
            'use_interactive_session_role_for_api_calls',
            'lf_tags',
            'glue_session_id',
            'glue_session_reuse',
            'datalake_formats',
            'enable_session_per_model',
            'group_session_id',
            'use_arrow',
            'enable_spark_seed_casting',
            'statement_poll_interval',
            'statement_poll_jitter_ratio',
            'statement_poll_backoff',
            'statement_poll_max_interval',
            'statement_poll_backoff_factor',
            'boto_retry_mode',
            'boto_retry_max_attempts',
            'skip_use_schema',
            'packages',
        ]
