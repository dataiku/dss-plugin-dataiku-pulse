from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import dataiku
from dataiku.customrecipe import get_output_names_for_role, get_plugin_config, get_recipe_config

from data_collection.audit_logs_modules.compact_silver_coordinator import CompactRunConfig, CompactStreamRunResult, run_compact_silver_streaming
from data_collection.audit_logs_modules.event_mapping_replay import CompactPartitionOutcome
from shared_runtime_logging import suppress_inherited_provider_debug_logging


SILVER_PREFIX = "silver/"
EVENT_MAPPING_CATEGORY = "event_mapping"
EVENT_MAPPING_PREFIX = f"{SILVER_PREFIX}category={EVENT_MAPPING_CATEGORY}/"
MINIMUM_AGE_DAYS = 1
PHASE3_FILTERS = {
    "category": EVENT_MAPPING_CATEGORY,
}
PHASE3_FILTER_SCOPE = f"category={EVENT_MAPPING_CATEGORY}"
MODULE_FILTER_CHOICES = {
    "all",
    "administration",
    "apis",
    "application_designer",
    "automation",
    "charts_dashboard",
    "coding",
    "containers",
    "dataset",
    "deployer",
    "flow",
    "folders",
    "genai_llm",
    "misc_recipes",
    "mlops",
    "other",
    "plugins",
    "projects",
    "reading_listing",
    "scenarios",
    "statistic_analytics",
    "unclassified",
    "user_maintenance",
    "visual_recipes",
    "webapps",
    "wiki_artical_discussions",
}
SAFE_PARTITION_VALUE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
OUTPUT_ROLE = "compact_silver_audit"
SELECTED_SCOPE_PREVIEW_LIMIT = 5
FAILED_SCOPE_SAMPLE_LIMIT = 5
AUDIT_COLUMNS = [
    "run_ts_utc",
    "run_id",
    "record_type",
    "project_key",
    "source_folder_lookup",
    "source_folder_id",
    "connection_type",
    "connection_name",
    "execution_environment",
    "worker_resolution_source",
    "python_visible_cpu_count",
    "configured_cores",
    "filter_scope",
    "utc_cutoff_date",
    "parallel_enabled",
    "requested_workers",
    "partition_cap",
    "selection_mode",
    "eligible_partition_count",
    "processed_partition_count",
    "dispatch_batch_size",
    "selected_partition_count",
    "selected_partition_scope",
    "selected_day",
    "selected_days",
    "replay_mode",
    "terminal_status",
    "files_read",
    "raw_rows",
    "rows_after_drop_duplicates",
    "input_rows",
    "input_columns",
    "rehydrated_rows",
    "rehydrated_columns",
    "mapper_rows",
    "mapper_columns",
    "mapper_groups",
    "normalized_plan_count",
    "written_count",
    "verified_count",
    "deleted_count",
    "retained_count",
    "run_epoch_ms",
    "message",
]


def get_dss_execution_environment() -> str:
    if os.environ.get("DKU_CONTAINER_EXEC") == "1":
        return str(os.environ.get("DKU_CONTAINER_EXEC_NAME") or "container")
    return "local"


def _resolve_single_role_name(*, role_name: str, names: list[str], expected_kind: str) -> str:
    if len(names) != 1:
        raise ValueError(f"Expected exactly one {expected_kind} for role {role_name!r}, got {len(names)}")
    name = str(names[0]).strip()
    if not name:
        raise ValueError(f"Resolved empty {expected_kind} name for role {role_name!r}")
    return name


def _resolve_batch_size(param_set: dict[str, Any]) -> int:
    return int(param_set.get("batch_size", 25))


def _resolve_bypass_boto3_s3_proxy(param_set: dict[str, Any]) -> bool:
    value = param_set.get("bypass_boto3_s3_proxy", False)
    if isinstance(value, bool):
        return value
    raise ValueError(
        "Invalid pulse_primary.bypass_boto3_s3_proxy; expected a boolean value"
    )


def _resolve_category_filter(recipe_config: dict[str, Any]) -> tuple[str, bool]:
    if "category_filter" not in recipe_config:
        return EVENT_MAPPING_CATEGORY, True
    category_filter = str(recipe_config.get("category_filter") or "").strip()
    if not category_filter:
        raise ValueError("Invalid compact SILVER category_filter: expected one safe nonempty partition value")
    if not SAFE_PARTITION_VALUE_PATTERN.fullmatch(category_filter):
        raise ValueError(
            f"Invalid compact SILVER category_filter={category_filter!r}; expected one safe partition value"
        )
    return category_filter, False


def _relative_prefix_for_category(category_filter: str) -> str:
    return f"{SILVER_PREFIX}category={category_filter}/"


def _resolve_module_filter(recipe_config: dict[str, Any]) -> str:
    module_filter = str(recipe_config.get("module_filter") or "all").strip()
    if not module_filter:
        module_filter = "all"
    if module_filter not in MODULE_FILTER_CHOICES:
        allowed_values = ", ".join(sorted(MODULE_FILTER_CHOICES))
        raise ValueError(
            f"Invalid compact SILVER module_filter={module_filter!r}; expected one of: {allowed_values}"
        )
    return module_filter


def _resolve_excluded_modules(
    recipe_config: dict[str, Any], *, module_filter: str
) -> tuple[str, ...]:
    exclude_filter = recipe_config.get("exclude_filter")
    if module_filter != "all" or not exclude_filter:
        return ()
    if isinstance(exclude_filter, str) or not isinstance(
        exclude_filter, list | tuple | set
    ):
        raise ValueError(
            "Invalid compact SILVER exclude_filter; expected a list of event-mapping module IDs"
        )

    allowed_modules = MODULE_FILTER_CHOICES - {"all"}
    excluded_modules: set[str] = set()
    for raw_value in exclude_filter:
        module = str(raw_value).strip() if isinstance(raw_value, str) else ""
        if not module or module not in allowed_modules:
            allowed_values = ", ".join(sorted(allowed_modules))
            raise ValueError(
                f"Invalid compact SILVER exclude_filter value={raw_value!r}; expected one of: {allowed_values}"
            )
        excluded_modules.add(module)
    return tuple(sorted(excluded_modules))


def _partition_filters_for_module_filter(module_filter: str) -> dict[str, str]:
    if module_filter == "all":
        return dict(PHASE3_FILTERS)
    return {**PHASE3_FILTERS, "module": module_filter}


def _partition_filters_for_scope(*, category_filter: str, module_filter: str) -> dict[str, str]:
    if category_filter != EVENT_MAPPING_CATEGORY:
        return {"category": category_filter}
    return _partition_filters_for_module_filter(module_filter)


def _filter_scope_for_module_filter(
    module_filter: str, *, excluded_modules: tuple[str, ...] = ()
) -> str:
    if module_filter == "all":
        if excluded_modules:
            return (
                f"{PHASE3_FILTER_SCOPE}; exclude_modules={','.join(excluded_modules)}"
            )
        return PHASE3_FILTER_SCOPE
    return f"{PHASE3_FILTER_SCOPE}; module={module_filter}"


def _filter_scope_for_scope(
    *, category_filter: str, module_filter: str, excluded_modules: tuple[str, ...] = ()
) -> str:
    if category_filter != EVENT_MAPPING_CATEGORY:
        return f"category={category_filter}"
    return _filter_scope_for_module_filter(module_filter, excluded_modules=excluded_modules)


def _processing_mode_for_scope(*, category_filter: str, normalize_silver_mode: bool) -> str:
    if not normalize_silver_mode:
        return "generic_compaction"
    if category_filter == EVENT_MAPPING_CATEGORY:
        return "event_mapping_replay"
    return "module_contract_normalization"


def _resolve_reprocess_compacted_files(recipe_config: dict[str, Any]) -> bool:
    return bool(recipe_config.get("reprocess_compacted_files", False))


def _format_selected_partition_preview(selected_partitions: list[Any], *, total_selected_count: int | None = None) -> str | None:
    scopes = [str(getattr(item, "partition_scope", "")).strip() for item in selected_partitions]
    scopes = [scope for scope in scopes if scope]
    if not scopes:
        return None
    preview = scopes[:SELECTED_SCOPE_PREVIEW_LIMIT]
    total_count = max(len(scopes), int(total_selected_count or 0))
    if total_count <= SELECTED_SCOPE_PREVIEW_LIMIT:
        return ", ".join(preview)
    omitted = total_count - SELECTED_SCOPE_PREVIEW_LIMIT
    return f"{', '.join(preview)} ... (+{omitted} more)"


def _new_audit_row_base(
    *,
    project_key: str,
    folder_lookup: str,
    execution_environment: str,
    storage_ctx: Any,
    worker_resolution: Any,
    filter_scope: str,
    queue_summary: Any,
    selection_mode: str,
    processed_partition_count: int,
    dispatch_batch_size: int,
) -> dict[str, Any]:
    return {
        "project_key": project_key,
        "source_folder_lookup": folder_lookup,
        "source_folder_id": storage_ctx.folder_id,
        "connection_type": storage_ctx.connection_type,
        "connection_name": storage_ctx.connection_name,
        "execution_environment": execution_environment,
        "worker_resolution_source": worker_resolution.resolution_source,
        "python_visible_cpu_count": worker_resolution.python_visible_cpu_count,
        "configured_cores": worker_resolution.configured_cores,
        "filter_scope": filter_scope,
        "utc_cutoff_date": queue_summary.cutoff_date.isoformat(),
        "parallel_enabled": worker_resolution.parallel_enabled,
        "requested_workers": worker_resolution.resolved_n_jobs,
        "partition_cap": worker_resolution.partition_cap,
        "selection_mode": selection_mode,
        "eligible_partition_count": queue_summary.eligible_partition_count,
        "processed_partition_count": processed_partition_count,
        "dispatch_batch_size": dispatch_batch_size,
        "selected_partition_count": queue_summary.eligible_partition_count,
    }


def _build_partition_outcome_rows(
    *,
    run_started_at: str,
    project_key: str,
    folder_lookup: str,
    execution_environment: str,
    stream_result: CompactStreamRunResult,
    filter_scope: str,
    selected_partitions: list[Any],
    outcomes: list[CompactPartitionOutcome],
) -> list[dict[str, Any]]:
    if len(outcomes) != len(selected_partitions):
        raise ValueError(
            "Compact SILVER recipe received mismatched selected partition/outcome counts: "
            f"partitions={len(selected_partitions)} outcomes={len(outcomes)}"
        )
    base = _new_audit_row_base(
        project_key=project_key,
        folder_lookup=folder_lookup,
        execution_environment=execution_environment,
        storage_ctx=stream_result.storage_ctx,
        worker_resolution=stream_result.worker_resolution,
        filter_scope=filter_scope,
        queue_summary=stream_result.queue_summary,
        selection_mode=stream_result.selection_mode,
        processed_partition_count=0,
        dispatch_batch_size=stream_result.dispatch_batch_size,
    )
    rows: list[dict[str, Any]] = []
    for partition, outcome in zip(selected_partitions, outcomes, strict=True):
        rows.append(
            {
                **base,
                "run_ts_utc": run_started_at,
                "run_id": run_started_at,
                "record_type": "partition_outcome",
                "selected_partition_scope": partition.partition_scope,
                "selected_day": outcome.day_scope,
                "selected_days": None,
                "replay_mode": outcome.replay_mode,
                "terminal_status": outcome.status,
                "files_read": outcome.files_read,
                "raw_rows": outcome.raw_rows,
                "rows_after_drop_duplicates": outcome.rows_after_drop_duplicates,
                "input_rows": outcome.input_rows,
                "input_columns": outcome.input_columns,
                "rehydrated_rows": outcome.rehydrated_rows,
                "rehydrated_columns": outcome.rehydrated_columns,
                "mapper_rows": outcome.mapper_rows,
                "mapper_columns": outcome.mapper_columns,
                "mapper_groups": outcome.mapper_groups,
                "normalized_plan_count": outcome.plan_count,
                "written_count": outcome.written_count,
                "verified_count": outcome.verified_count,
                "deleted_count": outcome.deleted_count,
                "retained_count": outcome.retained_count,
                "run_epoch_ms": outcome.run_epoch_ms,
                "message": outcome.message,
            }
        )
    return rows


def _build_summary_row(
    *,
    run_started_at: str,
    project_key: str,
    folder_lookup: str,
    execution_environment: str,
    stream_result: CompactStreamRunResult,
    filter_scope: str,
    replay_mode: str,
    processed_partition_count: int,
    aggregate_counts: dict[str, int],
    preview_partitions: list[Any],
) -> dict[str, Any]:
    base = _new_audit_row_base(
        project_key=project_key,
        folder_lookup=folder_lookup,
        execution_environment=execution_environment,
        storage_ctx=stream_result.storage_ctx,
        worker_resolution=stream_result.worker_resolution,
        filter_scope=filter_scope,
        queue_summary=stream_result.queue_summary,
        selection_mode=stream_result.selection_mode,
        processed_partition_count=processed_partition_count,
        dispatch_batch_size=stream_result.dispatch_batch_size,
    )
    return {
        **base,
        "run_ts_utc": run_started_at,
        "run_id": run_started_at,
        "record_type": "run_summary",
        "selected_partition_scope": None,
        "selected_day": None,
        "selected_days": _format_selected_partition_preview(
            preview_partitions,
            total_selected_count=max(
                stream_result.queue_summary.eligible_partition_count,
                processed_partition_count,
            ),
        ),
        "replay_mode": replay_mode,
        "terminal_status": "success" if aggregate_counts["failed_outcomes"] == 0 else "partial",
        "files_read": None,
        "raw_rows": None,
        "rows_after_drop_duplicates": None,
        "input_rows": None,
        "input_columns": None,
        "rehydrated_rows": None,
        "rehydrated_columns": None,
        "mapper_rows": None,
        "mapper_columns": None,
        "mapper_groups": None,
        "normalized_plan_count": None,
        "written_count": aggregate_counts["written_count"],
        "verified_count": aggregate_counts["verified_count"],
        "deleted_count": aggregate_counts["deleted_count"],
        "retained_count": aggregate_counts["retained_count"],
        "run_epoch_ms": None,
        "message": (
            f"mode={stream_result.execution_mode}; scanned={stream_result.queue_summary.total_matched_paths}; "
            f"filtered={stream_result.queue_summary.filtered_matching_paths}; eligible={stream_result.queue_summary.eligible_paths}; "
            f"eligible_partitions={stream_result.queue_summary.eligible_partition_count}; skipped_compact_outputs={stream_result.queue_summary.skipped_compact_outputs}; "
            f"included_compact_outputs={getattr(stream_result.queue_summary, 'included_compact_outputs', 0)}; "
            f"queue_memory_limit={stream_result.queue_memory_limit_setting or 'unset'}; requested_workers={stream_result.worker_resolution.resolved_n_jobs}"
        ),
    }


def _rows_to_dataframe(rows: list[dict[str, Any]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=AUDIT_COLUMNS)


def _open_audit_writer(dataset: Any, schema_df: pd.DataFrame):
    if hasattr(dataset, "write_schema_from_dataframe"):
        dataset.write_schema_from_dataframe(schema_df)
    elif hasattr(dataset, "write_with_schema"):
        dataset.write_with_schema(schema_df.iloc[0:0].copy())
    else:
        raise TypeError("Dataset does not support schema initialization for streamed audit output")

    if hasattr(dataset, "get_writer"):
        return dataset.get_writer()
    raise TypeError("Dataset does not support streamed writer access")


def _write_audit_batch(writer: Any, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    batch_df = _rows_to_dataframe(rows)
    if hasattr(writer, "write_dataframe"):
        writer.write_dataframe(batch_df)
        return
    if hasattr(writer, "write_row_dict"):
        for row in rows:
            writer.write_row_dict(row)
        return
    if hasattr(writer, "write_tuple"):
        for row in rows:
            writer.write_tuple(tuple(row.get(column) for column in AUDIT_COLUMNS))
        return
    raise TypeError("Dataset writer does not support streamed compact audit output")


def _format_failed_partition_scope_samples(samples: list[str], *, failed_count: int) -> str:
    if failed_count <= 0 or not samples:
        return ""
    omitted = max(failed_count - len(samples), 0)
    sample_text = ", ".join(samples)
    if omitted <= 0:
        return sample_text
    return f"{sample_text} ... (+{omitted} more)"


def _stream_audit_batch(
    *,
    writer: Any,
    run_started_at: str,
    project_key: str,
    folder_lookup: str,
    execution_environment: str,
    stream_result: CompactStreamRunResult,
    filter_scope: str,
    selected_partitions: list[Any],
    outcomes: list[CompactPartitionOutcome],
    preview_partitions: list[Any],
    aggregate_counts: dict[str, int],
    failed_partition_scopes: list[str],
) -> None:
    if len(preview_partitions) < SELECTED_SCOPE_PREVIEW_LIMIT:
        preview_partitions.extend(selected_partitions[: max(0, SELECTED_SCOPE_PREVIEW_LIMIT - len(preview_partitions))])
    if len(outcomes) != len(selected_partitions):
        raise ValueError(
            "Compact SILVER recipe received mismatched selected partition/outcome counts: "
            f"partitions={len(selected_partitions)} outcomes={len(outcomes)}"
        )
    aggregate_counts["processed_partition_count"] += len(outcomes)
    for partition, outcome in zip(selected_partitions, outcomes, strict=True):
        aggregate_counts["written_count"] += outcome.written_count
        aggregate_counts["verified_count"] += outcome.verified_count
        aggregate_counts["deleted_count"] += outcome.deleted_count
        aggregate_counts["retained_count"] += outcome.retained_count
        if outcome.status != "succeeded":
            aggregate_counts["failed_outcomes"] += 1
            if len(failed_partition_scopes) < FAILED_SCOPE_SAMPLE_LIMIT:
                failed_partition_scopes.append(str(partition.partition_scope))
    _write_audit_batch(
        writer,
        _build_partition_outcome_rows(
            run_started_at=run_started_at,
            project_key=project_key,
            folder_lookup=folder_lookup,
            execution_environment=execution_environment,
            stream_result=stream_result,
            filter_scope=filter_scope,
            selected_partitions=selected_partitions,
            outcomes=outcomes,
        ),
    )


def run():
    suppress_inherited_provider_debug_logging()

    project_key = dataiku.default_project_key()
    plugin_config = get_plugin_config() or {}
    recipe_config = get_recipe_config() or {}

    param_set = plugin_config.get("pulse_primary", {}) or {}
    category_filter, legacy_event_mapping_scope = _resolve_category_filter(recipe_config)
    normalize_silver_mode = bool(recipe_config.get("normalize_silver", False))
    reprocess_compacted_files = _resolve_reprocess_compacted_files(recipe_config)
    if reprocess_compacted_files and not normalize_silver_mode:
        raise ValueError(
            "Compact SILVER reprocess_compacted_files requires normalize_silver=true"
        )
    if category_filter == EVENT_MAPPING_CATEGORY:
        module_filter = _resolve_module_filter(recipe_config)
        excluded_modules = _resolve_excluded_modules(
            recipe_config, module_filter=module_filter
        )
    else:
        module_filter = "all"
        excluded_modules = ()
    partition_filters = _partition_filters_for_scope(
        category_filter=category_filter, module_filter=module_filter
    )
    filter_scope = _filter_scope_for_scope(
        category_filter=category_filter,
        module_filter=module_filter,
        excluded_modules=excluded_modules,
    )
    processing_mode = _processing_mode_for_scope(
        category_filter=category_filter, normalize_silver_mode=normalize_silver_mode
    )

    source_folder_lookup = str(param_set.get("pulse_partitioned_data") or "partitioned_data")
    audit_dataset_name = _resolve_single_role_name(
        role_name=OUTPUT_ROLE,
        names=get_output_names_for_role(OUTPUT_ROLE),
        expected_kind="dataset output",
    )
    execution_environment = get_dss_execution_environment()
    batch_size = _resolve_batch_size(param_set)
    bypass_boto3_s3_proxy = _resolve_bypass_boto3_s3_proxy(param_set)

    dataset = dataiku.Dataset(audit_dataset_name)
    writer = _open_audit_writer(dataset, pd.DataFrame(columns=AUDIT_COLUMNS))
    run_started_at = datetime.now(timezone.utc).isoformat()
    preview_partitions: list[Any] = []
    aggregate_counts = {
        "processed_partition_count": 0,
        "written_count": 0,
        "verified_count": 0,
        "deleted_count": 0,
        "retained_count": 0,
        "failed_outcomes": 0,
    }
    failed_partition_scopes: list[str] = []

    try:
        stream_result = run_compact_silver_streaming(
            CompactRunConfig(
                project_key=project_key,
                folder_lookup=source_folder_lookup,
                relative_prefix=_relative_prefix_for_category(category_filter),
                partition_filters=partition_filters,
                minimum_age_days=MINIMUM_AGE_DAYS,
                normalize_silver_mode=normalize_silver_mode,
                processing_mode=processing_mode,
                param_set=param_set,
                execution_environment=execution_environment,
                batch_size=batch_size,
                excluded_modules=excluded_modules,
                selection_mode="all_eligible_filtered",
                reprocess_compacted_files=reprocess_compacted_files,
                bypass_boto3_s3_proxy=bypass_boto3_s3_proxy,
            ),
            on_outcomes=lambda stream_result, selected_partitions, outcomes: _stream_audit_batch(
                writer=writer,
                run_started_at=run_started_at,
                project_key=project_key,
                folder_lookup=source_folder_lookup,
                execution_environment=execution_environment,
                stream_result=stream_result,
                filter_scope=filter_scope,
                selected_partitions=selected_partitions,
                outcomes=outcomes,
                preview_partitions=preview_partitions,
                aggregate_counts=aggregate_counts,
                failed_partition_scopes=failed_partition_scopes,
            ),
        )
        _write_audit_batch(
            writer,
            [
                _build_summary_row(
                    run_started_at=run_started_at,
                    project_key=project_key,
                    folder_lookup=source_folder_lookup,
                    execution_environment=execution_environment,
                    stream_result=stream_result,
                    filter_scope=filter_scope,
                    replay_mode=processing_mode,
                    processed_partition_count=aggregate_counts["processed_partition_count"],
                    aggregate_counts=aggregate_counts,
                    preview_partitions=preview_partitions,
                )
            ],
        )
    finally:
        if hasattr(writer, "close"):
            writer.close()

    if aggregate_counts["failed_outcomes"] > 0:
        sample_text = _format_failed_partition_scope_samples(
            failed_partition_scopes,
            failed_count=aggregate_counts["failed_outcomes"],
        )
        raise RuntimeError(
            "Compact SILVER recipe completed with non-success partition outcomes: "
            f"failed_count={aggregate_counts['failed_outcomes']}"
            + (f"; samples={sample_text}" if sample_text else "")
        )

    return {
        "project_key": project_key,
        "source_folder_lookup": source_folder_lookup,
        "audit_dataset": audit_dataset_name,
        "selection_mode": stream_result.selection_mode,
        "eligible_partition_count": stream_result.queue_summary.eligible_partition_count,
        "processed_partition_count": aggregate_counts["processed_partition_count"],
        "execution_environment": execution_environment,
        "parallel_enabled": stream_result.worker_resolution.parallel_enabled,
        "requested_workers": stream_result.worker_resolution.resolved_n_jobs,
        "partition_cap": stream_result.worker_resolution.partition_cap,
        "dispatch_batch_size": stream_result.dispatch_batch_size,
        "queue_memory_limit": stream_result.queue_memory_limit_setting,
        "category_filter": category_filter,
        "legacy_event_mapping_scope": legacy_event_mapping_scope,
        "normalize_silver": normalize_silver_mode,
        "processing_mode": processing_mode,
        "connection_type": stream_result.storage_ctx.connection_type,
        "connection_name": stream_result.storage_ctx.connection_name,
    }


if __name__ == "__main__":
    run()
