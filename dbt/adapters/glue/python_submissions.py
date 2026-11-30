from dataclasses import dataclass, fields, replace
import time
from typing import Any, Dict, List, Optional

from dbt.adapters.base import PythonJobHelper
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.glue import GlueCredentials


@dataclass(frozen=True)
class PythonSessionConfig:
    """Glue session settings a python model may override via `dbt.config()`.

    Only these fields are read from the model config; everything else dbt puts
    in there (tags, schema, docs, contract, ...) is ignored.
    """

    packages: Optional[List[str]] = None
    packages_strategy: Optional[str] = None
    worker_type: Optional[str] = None
    workers: Optional[int] = None
    extra_py_files: Optional[str] = None
    extra_jars: Optional[str] = None
    default_arguments: Optional[str] = None
    conf: Optional[str] = None
    glue_version: Optional[str] = None
    connections: Optional[str] = None
    idle_timeout: Optional[int] = None
    datalake_formats: Optional[str] = None

    @classmethod
    def from_model_config(cls, config: Dict[str, Any]) -> "PythonSessionConfig":
        values = {f.name: config.get(f.name) for f in fields(cls)}
        if isinstance(values["packages"], str):
            values["packages"] = [p.strip() for p in values["packages"].split(",") if p.strip()]
        # dbt defaults `packages` to [] for every model; treat that as "not set"
        if not values["packages"]:
            values["packages"] = None
        return cls(**values)

    def overrides(self) -> Dict[str, Any]:
        return {
            f.name: getattr(self, f.name)
            for f in fields(self)
            if getattr(self, f.name) is not None
        }

    def apply_to(self, credentials: GlueCredentials) -> GlueCredentials:
        """Return a copy of `credentials` with the overrides applied.

        The adapter's credentials object is shared across the whole run, so it
        must not be mutated, otherwise one model's settings leak into the next.
        """
        overrides = self.overrides()
        return replace(credentials, **overrides) if overrides else credentials


class GluePythonJobHelper(PythonJobHelper):
    def __init__(self, parsed_model: Dict, credentials: GlueCredentials) -> None:
        self.identifier = parsed_model["alias"]
        self.schema = parsed_model["schema"]
        self.parsed_model = parsed_model

        # Session settings from `dbt.config()` override the profile for this model only
        self.session_config = PythonSessionConfig.from_model_config(
            parsed_model.get("config") or {}
        )
        self.credentials = self.session_config.apply_to(credentials)

        self.timeout = self.parsed_model["config"].get("timeout", 60 * 60)  # Default 1 hour
        self.polling_interval = 10

    def submit(self, compiled_code: str) -> None:
        """Submit Python code to existing Glue session for execution"""
        # Import here to avoid circular imports
        from dbt.adapters.glue.gluedbapi.connection import GlueConnection

        # Create connection using existing logic (reuses session creation)
        connection = GlueConnection(self.credentials)

        # Establish connection by getting cursor (this triggers session creation/reuse)
        cursor = connection.cursor()

        # Get the Glue client and session ID from the existing connection
        glue_client = connection.client
        session_id = connection.session_id

        print(f"DEBUG: Using Glue session: {session_id}")

        try:
            # Run the actual Python code
            statement_id = self._run_statement(glue_client, session_id, compiled_code)

            # Wait for completion
            self._wait_for_statement_completion(glue_client, session_id, statement_id)

        except Exception as e:
            raise DbtRuntimeError(f"Python model execution failed: {str(e)}")

    def _run_statement(self, glue_client, session_id, code):
        """Run a Python statement in the existing Glue session"""
        response = glue_client.run_statement(SessionId=session_id, Code=code)
        return response["Id"]

    def _wait_for_statement_completion(self, glue_client, session_id, statement_id):
        """Wait for a statement to complete execution"""
        start_time = time.time()
        while time.time() - start_time < self.timeout:
            response = glue_client.get_statement(SessionId=session_id, Id=statement_id)
            state = response["Statement"]["State"]

            if state == "AVAILABLE":
                # Check for errors
                output = response["Statement"].get("Output", {})
                status = output.get("Status", "")
                if status == "error":
                    error_message = output.get("ErrorName", "")
                    error_value = output.get("ErrorValue", "")
                    traceback = output.get("Traceback", "")

                    # Print the full output for debugging
                    print(f"DEBUG: Statement output: {output}")

                    raise DbtRuntimeError(
                        f"Python model failed with error: {error_message}\n{error_value}\n{traceback}"
                    )

                elif status == "ok":
                    # Print the output for debugging
                    print(f"DEBUG: Statement completed successfully. Output: {output}")
                    return

                raise DbtRuntimeError(
                    f"This error code should not appear. Status: {status}\n"
                    "Please open an issue at https://github.com/aws-samples/dbt-glue/issues\n"
                )

            elif state in ("CANCELLED", "ERROR"):
                raise DbtRuntimeError(f"Statement execution failed with state: {state}")

            time.sleep(self.polling_interval)

        raise DbtRuntimeError("Timed out waiting for statement to complete")
