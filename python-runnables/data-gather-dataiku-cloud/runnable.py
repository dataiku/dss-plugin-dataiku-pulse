from __future__ import annotations

import copy
import logging
import re
from datetime import date, timedelta
from typing import Any

import dataiku
from dataiku.runnables import ResultTable, Runnable

from data_collection.data_collection.instance import resolve_instance_identity
from data_collection.helper import get_param_set

logger = logging.getLogger(__name__)

DATASET_NAME = "dku-audit-log"
DATE_VARIABLE = "pulse_audit_date"
DEFAULT_PATH = "/audit-logs/design/${pulse_audit_date}"


class SetupConfigurationError(ValueError):
    """A safe, actionable setup configuration error."""


def _selected_date(config: dict[str, Any]) -> tuple[date, str]:
    specific = config.get("use_specific_date", False)
    if not isinstance(specific, bool):
        raise SetupConfigurationError("use_specific_date must be a boolean")
    if not specific:
        return date.today() - timedelta(days=1), "server-local yesterday"
    value = config.get("specific_date")
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        raise SetupConfigurationError("specific_date must be a valid YYYY-MM-DD calendar date")
    try:
        return date.fromisoformat(value), "specific date"
    except ValueError as exc:
        raise SetupConfigurationError("specific_date must be a valid YYYY-MM-DD calendar date") from exc


def _validate_dataset(settings: dict[str, Any]) -> None:
    params = settings.get("params")
    if settings.get("type") != "S3" or not isinstance(params, dict):
        raise SetupConfigurationError("Existing dku-audit-log dataset must be S3; correct it manually")
    if params.get("connection") != DATASET_NAME:
        raise SetupConfigurationError("Existing dku-audit-log dataset must use the dku-audit-log connection; correct it manually")
    path = params.get("path")
    if not isinstance(path, str) or not re.fullmatch(r"/[^$]+/\$\{pulse_audit_date\}/?", path):
        raise SetupConfigurationError("Existing dku-audit-log path must end at /${pulse_audit_date}; correct it manually")


class MyRunnable(Runnable):
    """Configure the cloud audit dataset without publishing data."""

    def __init__(self, project_key, config, plugin_config):
        self.project_key = project_key
        self.config = {} if config is None else config
        self.plugin_config = {} if plugin_config is None else plugin_config

    def get_progress_target(self):
        return None

    def run(self, progress_callback):
        stage = "configuration"
        variable_state = "unchanged"
        dataset_state = "unchanged"
        try:
            if not isinstance(self.config, dict):
                raise SetupConfigurationError("Runnable configuration must be an object")
            if not isinstance(self.plugin_config, dict) or not isinstance(self.plugin_config.get("pulse_primary"), dict):
                raise SetupConfigurationError("A valid pulse_primary preset is required")
            selected, mode = _selected_date(self.config)
            date_value = selected.strftime("%Y/%m/%d")
            param_set = get_param_set(self.plugin_config)

            stage = "local identity"
            client = dataiku.api_client()
            identity = resolve_instance_identity(client, param_set.get("worker_hosts"))
            if not identity.identity:
                raise SetupConfigurationError("Could not determine instance_name (nodeId/installId)")

            stage = "connection check"
            if DATASET_NAME not in client.list_connections():
                raise SetupConfigurationError("Connection dku-audit-log is missing; ask an administrator to configure it")

            stage = "dataset inspection"
            project = client.get_project(self.project_key)
            exists = any(item.get("name") == DATASET_NAME for item in project.list_datasets())
            if exists:
                _validate_dataset(project.get_dataset(DATASET_NAME).get_settings().get_raw())

            stage = "variable inspection"
            variables = project.get_variables()
            if not isinstance(variables, dict) or not isinstance(variables.get("standard"), dict) or not isinstance(variables.get("local"), dict):
                raise SetupConfigurationError("Project variables must contain standard and local dictionaries")
            if DATE_VARIABLE in variables["local"]:
                raise SetupConfigurationError("Local pulse_audit_date may shadow the standard variable; resolve it manually")
            updated = copy.deepcopy(variables)
            updated["standard"][DATE_VARIABLE] = date_value
            if updated != variables:
                stage = "date variable update"
                variable_state = "update attempted; outcome unknown"
                project.set_variables(updated)
                variable_state = "updated"

            if exists:
                dataset_state = "reused"
            else:
                stage = "dataset creation"
                dataset_state = "creation attempted; outcome unknown"
                dataset = project.create_dataset(
                    dataset_name=DATASET_NAME,
                    type="S3",
                    params={"connection": DATASET_NAME, "path": DEFAULT_PATH},
                )
                dataset_state = "created"
                stage = "dataset autodetection"
                settings = dataset.autodetect_settings()
                stage = "dataset settings save"
                settings.save()

            result = ResultTable()
            result.add_column(1, "item", "STRING")
            result.add_column(2, "value", "STRING")
            for item, value in [
                ("outcome", "SETUP ONLY, NOT PUBLISHED"),
                ("project", self.project_key),
                ("source_date", selected.isoformat()),
                ("date_mode", mode),
                ("date_variable", f"standard.{DATE_VARIABLE}={date_value}"),
                ("dataset", f"{DATASET_NAME}: {dataset_state}"),
                ("identity", str(identity.identity)),
                ("identity_method", identity.method),
                ("identity_fallback_reason", identity.fallback_reason or ""),
            ]:
                result.add_record([item, value])
            return result
        except Exception as exc:
            logger.exception("Cloud audit setup failed at stage %s", stage)
            detail = str(exc) if isinstance(exc, SetupConfigurationError) else type(exc).__name__
            raise RuntimeError(
                f"Cloud audit setup failed at {stage}: {detail}; "
                f"date variable {variable_state}; dataset {dataset_state}. "
                "Review setup and correct configuration manually; no automatic cleanup was performed."
            ) from exc
