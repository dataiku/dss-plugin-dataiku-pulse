from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pytest

from data_collection.audit_logs_modules import compact_silver_coordinator as coordinator


def _selected_partition(
    day: str, *, module: str = "administration", instance_name: str = "alpha"
) -> SimpleNamespace:
    return SimpleNamespace(
        year="2026",
        month="08",
        day=day,
        category="event_mapping",
        module=module,
        instance_name=instance_name,
        partition_scope=f"category=event_mapping; module={module}; instance_name={instance_name}; date=2026/08/{day}",
        relative_paths=[
            f"/silver/.../day={day}/source-a.parquet",
            f"/silver/.../day={day}/source-b.parquet",
        ],
    )


def test_local_parallel_resolution_uses_preset_cores(monkeypatch):
    monkeypatch.setattr(coordinator.os, "cpu_count", lambda: 8)

    resolution = coordinator.resolve_worker_resolution(
        param_set={"do_parallel": True, "cores": 2},
        execution_environment="local",
    )

    assert resolution.resolution_source == "local_preset"
    assert resolution.parallel_enabled is True
    assert resolution.configured_cores == 2
    assert resolution.resolved_n_jobs == 2
    assert resolution.partition_cap == 2
    assert resolution.python_visible_cpu_count == 8


def test_local_sequential_resolution_retains_partition_cap(monkeypatch):
    monkeypatch.setattr(coordinator.os, "cpu_count", lambda: 8)

    resolution = coordinator.resolve_worker_resolution(
        param_set={"do_parallel": False, "cores": 2},
        execution_environment="local",
    )

    assert resolution.resolution_source == "local_preset"
    assert resolution.parallel_enabled is False
    assert resolution.configured_cores == 2
    assert resolution.resolved_n_jobs == 1
    assert resolution.partition_cap == 2


def test_container_resolution_caps_workers_and_preserves_visible_cpu_diagnostics(monkeypatch):
    monkeypatch.setattr(coordinator.os, "cpu_count", lambda: 8)

    resolution = coordinator.resolve_worker_resolution(
        param_set={"do_parallel": False, "cores": 2},
        execution_environment="container-name",
    )

    assert resolution.resolution_source == "container_auto_capped"
    assert resolution.parallel_enabled is True
    assert resolution.configured_cores is None
    assert resolution.resolved_n_jobs == 1
    assert resolution.partition_cap == 1
    assert resolution.python_visible_cpu_count == 8
    assert resolution.uncapped_auto_worker_count == 7


def test_container_resolution_handles_missing_or_one_cpu(monkeypatch):
    monkeypatch.setattr(coordinator.os, "cpu_count", lambda: None)
    resolution = coordinator.resolve_worker_resolution(
        param_set={}, execution_environment="container-name"
    )
    assert resolution.resolved_n_jobs == 1
    assert resolution.partition_cap == 1

    monkeypatch.setattr(coordinator.os, "cpu_count", lambda: 1)
    resolution = coordinator.resolve_worker_resolution(
        param_set={}, execution_environment="container-name"
    )
    assert resolution.resolved_n_jobs == 1
    assert resolution.partition_cap == 1


def test_run_partition_jobs_sequential_and_parallel_paths(monkeypatch):
    selected_partitions = [_selected_partition("23"), _selected_partition("22")]
    seen = {"processed": []}

    monkeypatch.setattr(
        coordinator,
        "_process_partition_job",
        lambda **kwargs: seen["processed"].append(kwargs["selected_partition"].day)
        or SimpleNamespace(status="succeeded", day=kwargs["selected_partition"].day),
    )

    execution_mode, outcomes = coordinator.run_partition_jobs(
        storage_ctx=object(),
        target=object(),
        selected_partitions=selected_partitions,
        normalize_silver_mode=False,
        do_parallel=False,
        n_jobs=3,
        batch_size=25,
    )

    assert execution_mode == "sequential"
    assert seen["processed"] == ["23", "22"]
    assert [outcome.day for outcome in outcomes] == ["23", "22"]

    seen_parallel = {}

    class FakeParallel:
        def __init__(self, *, n_jobs, prefer):
            seen_parallel["init"] = {"n_jobs": n_jobs, "prefer": prefer}

        def __call__(self, tasks):
            task_list = list(tasks)
            seen_parallel["task_count"] = len(task_list)
            return [task() for task in task_list]

    monkeypatch.setattr(coordinator, "Parallel", FakeParallel)
    monkeypatch.setattr(
        coordinator, "delayed", lambda fn: (lambda **kwargs: (lambda: fn(**kwargs)))
    )

    execution_mode, outcomes = coordinator.run_partition_jobs(
        storage_ctx=object(),
        target=object(),
        selected_partitions=selected_partitions,
        normalize_silver_mode=False,
        do_parallel=True,
        n_jobs=2,
        batch_size=25,
    )

    assert execution_mode == "joblib_threads"
    assert seen_parallel == {
        "init": {"n_jobs": 2, "prefer": "threads"},
        "task_count": 2,
    }
    assert [outcome.day for outcome in outcomes] == ["23", "22"]


def test_run_compact_silver_uses_shared_selection_and_dispatch(monkeypatch):
    selected_batch = SimpleNamespace(
        filtered_matching_paths=4,
        selected_partitions=[_selected_partition("23"), _selected_partition("22")],
    )
    storage_ctx = SimpleNamespace(connection_type="EC2")
    seen = {}

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "select_latest_partition_paths_batch",
        lambda *args, **kwargs: (seen.__setitem__("selector", kwargs), selected_batch)[
            1
        ],
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            seen.__setitem__("run_partition_jobs", kwargs),
            ("sequential", [SimpleNamespace(status="succeeded")]),
        )[1],
    )

    result = coordinator.run_compact_silver(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={"do_parallel": True, "cores": 2},
            execution_environment="local",
            batch_size=25,
        )
    )

    assert seen["selector"]["partition_count"] == 2
    assert result.storage_ctx is storage_ctx
    assert result.selected_batch is selected_batch
    assert result.execution_mode == "sequential"
    assert result.provider_label == "AWS/S3"
    assert result.worker_resolution.partition_cap == 2


def test_run_compact_silver_recipe_mode_uses_all_eligible_selection_and_worker_sized_batches(
    monkeypatch,
):
    selected_batch = SimpleNamespace(
        filtered_matching_paths=6,
        selected_partitions=[
            _selected_partition("23"),
            _selected_partition("22"),
            _selected_partition("21"),
        ],
    )
    seen = {}

    def fake_build_storage_context(**kwargs):
        seen.setdefault("storage_context_kwargs", []).append(kwargs)
        return SimpleNamespace(
            connection_type="EC2",
            folder_id="folder",
            bypass_boto3_s3_proxy=kwargs.get("bypass_boto3_s3_proxy", False),
        )

    monkeypatch.setattr(coordinator, "build_storage_context", fake_build_storage_context)
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="container-name",
            resolution_source="container_auto_capped",
            python_visible_cpu_count=8,
            configured_cores=None,
            parallel_enabled=True,
            resolved_n_jobs=1,
            partition_cap=1,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "select_all_eligible_partition_paths_batch",
        lambda *args, **kwargs: (
            seen.__setitem__("selector_kwargs", kwargs),
            selected_batch,
        )[1],
    )

    def fake_run_partition_jobs(**kwargs):
        seen["run_partition_jobs"] = kwargs
        return "joblib_threads", [
            SimpleNamespace(status="succeeded") for _ in kwargs["selected_partitions"]
        ]

    monkeypatch.setattr(coordinator, "run_partition_jobs", fake_run_partition_jobs)

    result = coordinator.run_compact_silver(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={"do_parallel": False, "cores": 2, "batch_size": 25},
            execution_environment="container-name",
            batch_size=25,
            selection_mode="all_eligible_filtered",
            bypass_boto3_s3_proxy=True,
        )
    )

    assert seen["selector_kwargs"] == {
        "relative_prefix": "silver/category=event_mapping/",
        "suffix": ".parquet",
        "partition_filters": {"category": "event_mapping"},
        "minimum_age_days": 3,
    }
    assert seen["run_partition_jobs"]["batch_size"] == 1
    assert seen["run_partition_jobs"]["n_jobs"] == 1
    assert seen["run_partition_jobs"]["storage_ctx"].bypass_boto3_s3_proxy is True
    assert (
        seen["run_partition_jobs"]["storage_ctx_factory"]().bypass_boto3_s3_proxy
        is True
    )
    assert all(
        kwargs["bypass_boto3_s3_proxy"] is True
        for kwargs in seen["storage_context_kwargs"]
    )
    assert result.selection_mode == "all_eligible_filtered"
    assert result.dispatch_batch_size == 1


def test_run_compact_silver_local_sequential_recipe_mode_uses_partition_cap_for_batches(
    monkeypatch,
):
    selected_batch = SimpleNamespace(
        filtered_matching_paths=4,
        selected_partitions=[
            _selected_partition("23"),
            _selected_partition("22"),
            _selected_partition("21"),
        ],
    )
    seen = {}

    def fake_build_storage_context(**kwargs):
        seen.setdefault("storage_context_kwargs", []).append(kwargs)
        return SimpleNamespace(
            connection_type="EC2",
            folder_id="folder",
            bypass_boto3_s3_proxy=kwargs.get("bypass_boto3_s3_proxy", False),
        )

    monkeypatch.setattr(coordinator, "build_storage_context", fake_build_storage_context)
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "select_all_eligible_partition_paths_batch",
        lambda *args, **kwargs: selected_batch,
    )

    def fake_run_partition_jobs(**kwargs):
        seen["run_partition_jobs"] = kwargs
        return "sequential", [
            SimpleNamespace(status="succeeded") for _ in kwargs["selected_partitions"]
        ]

    monkeypatch.setattr(coordinator, "run_partition_jobs", fake_run_partition_jobs)

    result = coordinator.run_compact_silver(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={"do_parallel": False, "cores": 2, "batch_size": 25},
            execution_environment="local",
            batch_size=25,
            selection_mode="all_eligible_filtered",
        )
    )

    assert seen["run_partition_jobs"]["do_parallel"] is False
    assert seen["run_partition_jobs"]["n_jobs"] == 1
    assert seen["run_partition_jobs"]["batch_size"] == 2
    assert result.dispatch_batch_size == 2


def test_run_compact_silver_streaming_uses_queue_batches_and_cleans_up(monkeypatch):
    seen = {"status_updates": [], "callbacks": []}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(temp_dir="tmp", memory_limit_setting="4096MiB")
            self.calls = 0

        def replace_module_manifest(self, *, module_prefixes):
            seen["module_prefixes"] = module_prefixes
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                )
            ]

        def populate_from_discovery(self, **kwargs):
            seen["populate"] = kwargs
            return SimpleNamespace(
                total_matched_paths=10,
                filtered_matching_paths=9,
                skipped_compact_outputs=1,
                excluded_recent_paths=2,
                eligible_paths=6,
                eligible_partition_count=3,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            seen.setdefault("batch_sizes", []).append(batch_size)
            self.calls += 1
            if self.calls == 1:
                return SimpleNamespace(
                    selected_partitions=[
                        _selected_partition("23"),
                        _selected_partition("22"),
                    ]
                )
            if self.calls == 2:
                return SimpleNamespace(selected_partitions=[_selected_partition("21")])
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            seen["status_updates"].append((partition.day, status))

        def remaining_pending_partition_count(self):
            return max(0, 3 - len(seen["status_updates"]))

        def mark_module_status(self, *, module, status):
            seen.setdefault("module_status_updates", []).append((module, status))

        def release_module_paths(self, *, module):
            seen.setdefault("released_modules", []).append(module)

        def close(self):
            seen["closed"] = True

    def fake_build_storage_context(**kwargs):
        seen.setdefault("storage_context_kwargs", []).append(kwargs)
        return SimpleNamespace(
            connection_type="EC2",
            folder_id="folder",
            bypass_boto3_s3_proxy=kwargs.get("bypass_boto3_s3_proxy", False),
        )

    monkeypatch.setattr(coordinator, "build_storage_context", fake_build_storage_context)
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            ["silver/category=event_mapping/module=administration/"]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="container",
            resolution_source="container_auto_capped",
            python_visible_cpu_count=8,
            configured_cores=None,
            parallel_enabled=True,
            resolved_n_jobs=2,
            partition_cap=7,
        ),
    )

    def fake_run_partition_jobs(**kwargs):
        seen.setdefault("worker_context_modes", []).append(
            kwargs["storage_ctx_factory"]().bypass_boto3_s3_proxy
        )
        return "joblib_threads", [
            SimpleNamespace(
                status="succeeded",
                retained_count=0,
                day_scope=f"2026/08/{partition.day}",
            )
            for partition in kwargs["selected_partitions"]
        ]

    monkeypatch.setattr(coordinator, "run_partition_jobs", fake_run_partition_jobs)

    result = coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="container",
            batch_size=25,
            selection_mode="all_eligible_filtered",
            bypass_boto3_s3_proxy=True,
        ),
        on_outcomes=lambda stream_result, selected_partitions, outcomes: seen[
            "callbacks"
        ].append(
            (
                stream_result.dispatch_batch_size,
                [partition.day for partition in selected_partitions],
                [outcome.status for outcome in outcomes],
            )
        ),
    )

    assert seen["module_prefixes"] == [
        "silver/category=event_mapping/module=administration/"
    ]
    assert seen["populate"]["partition_filters"] == {
        "category": "event_mapping",
        "module": "administration",
    }
    assert seen["populate"]["storage_ctx"].bypass_boto3_s3_proxy is True
    assert seen["worker_context_modes"] == [True, True]
    assert all(
        kwargs["bypass_boto3_s3_proxy"] is True
        for kwargs in seen["storage_context_kwargs"]
    )
    assert seen["batch_sizes"] == [2, 2, 2]
    assert seen["status_updates"] == [
        ("23", "succeeded"),
        ("22", "succeeded"),
        ("21", "succeeded"),
    ]
    assert seen["callbacks"] == [
        (2, ["23", "22"], ["succeeded", "succeeded"]),
        (2, ["21"], ["succeeded"]),
    ]
    assert result.queue_summary.eligible_partition_count == 3
    assert seen["released_modules"] == ["administration"]
    assert seen["closed"] is True


def test_run_compact_silver_streaming_module_filter_only_lists_matching_manifest_entry(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"populated_modules": [], "status_modules": [], "released_modules": []}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")
            self.calls = 0

        def replace_module_manifest(self, *, module_prefixes):
            seen["module_prefixes"] = module_prefixes
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="folders",
                    relative_prefix="silver/category=event_mapping/module=folders/",
                    status="pending",
                ),
            ]

        def populate_from_discovery(self, **kwargs):
            module = kwargs["partition_filters"]["module"]
            seen["populated_modules"].append(module)
            seen["populate_prefix"] = kwargs["relative_prefix"]
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            self.calls += 1
            if self.calls == 1:
                return SimpleNamespace(
                    selected_partitions=[_selected_partition("23", module="folders")]
                )
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            seen["partition_status"] = (partition.module, status)

        def remaining_pending_partition_count(self):
            return 0

        def mark_module_status(self, *, module, status):
            seen["status_modules"].append(module)

        def release_module_paths(self, *, module):
            seen["released_modules"].append(module)

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            [
                "silver/category=event_mapping/module=administration/",
                "silver/category=event_mapping/module=folders/",
            ]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [SimpleNamespace(status="succeeded", retained_count=0)],
        ),
    )

    result = coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping", "module": "folders"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="local",
            batch_size=25,
            selection_mode="all_eligible_filtered",
        ),
        on_outcomes=lambda *_args: None,
    )

    assert seen["module_prefixes"] == [
        "silver/category=event_mapping/module=administration/",
        "silver/category=event_mapping/module=folders/",
    ]
    assert seen["populated_modules"] == ["folders"]
    assert seen["populate_prefix"] == "silver/category=event_mapping/module=folders/"
    assert seen["status_modules"] == ["folders", "folders", "folders"]
    assert seen["released_modules"] == ["folders"]
    assert seen["partition_status"] == ("folders", "succeeded")
    assert result.queue_summary.eligible_partition_count == 1
    assert seen["closed"] is True


def test_run_compact_silver_streaming_excluded_modules_never_reach_discovery_or_jobs(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {
        "populated_modules": [],
        "job_modules": [],
        "status_modules": [],
        "released_modules": [],
    }

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")
            self.calls_by_module = {"administration": 0}

        def replace_module_manifest(self, *, module_prefixes):
            seen["module_prefixes"] = module_prefixes
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="containers",
                    relative_prefix="silver/category=event_mapping/module=containers/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="folders",
                    relative_prefix="silver/category=event_mapping/module=folders/",
                    status="pending",
                ),
            ]

        def populate_from_discovery(self, **kwargs):
            module = kwargs["partition_filters"]["module"]
            seen["populated_modules"].append(module)
            assert module == "administration"
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            self.calls_by_module["administration"] += 1
            if self.calls_by_module["administration"] == 1:
                return SimpleNamespace(
                    selected_partitions=[
                        _selected_partition("23", module="administration")
                    ]
                )
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            seen["partition_status"] = (partition.module, status)

        def remaining_pending_partition_count(self):
            return 0

        def mark_module_status(self, *, module, status):
            seen["status_modules"].append(module)

        def release_module_paths(self, *, module):
            seen["released_modules"].append(module)

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            [
                "silver/category=event_mapping/module=administration/",
                "silver/category=event_mapping/module=containers/",
                "silver/category=event_mapping/module=folders/",
            ]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )

    def fake_run_partition_jobs(**kwargs):
        modules = [partition.module for partition in kwargs["selected_partitions"]]
        seen["job_modules"].extend(modules)
        assert modules == ["administration"]
        return "sequential", [SimpleNamespace(status="succeeded", retained_count=0)]

    monkeypatch.setattr(coordinator, "run_partition_jobs", fake_run_partition_jobs)

    result = coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="local",
            batch_size=25,
            excluded_modules=("containers", "folders"),
            selection_mode="all_eligible_filtered",
        ),
        on_outcomes=lambda *_args: None,
    )

    assert seen["module_prefixes"] == [
        "silver/category=event_mapping/module=administration/",
        "silver/category=event_mapping/module=containers/",
        "silver/category=event_mapping/module=folders/",
    ]
    assert seen["populated_modules"] == ["administration"]
    assert seen["job_modules"] == ["administration"]
    assert seen["status_modules"] == [
        "administration",
        "administration",
        "administration",
    ]
    assert seen["released_modules"] == ["administration"]
    assert seen["partition_status"] == ("administration", "succeeded")
    assert result.queue_summary.eligible_partition_count == 1
    assert seen["closed"] is True


def test_run_compact_silver_streaming_single_module_filter_ignores_excluded_modules(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"populated_modules": [], "released_modules": []}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")
            self.calls = 0

        def replace_module_manifest(self, *, module_prefixes):
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="folders",
                    relative_prefix="silver/category=event_mapping/module=folders/",
                    status="pending",
                ),
            ]

        def populate_from_discovery(self, **kwargs):
            module = kwargs["partition_filters"]["module"]
            seen["populated_modules"].append(module)
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            self.calls += 1
            if self.calls == 1:
                return SimpleNamespace(
                    selected_partitions=[_selected_partition("23", module="folders")]
                )
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            pass

        def remaining_pending_partition_count(self):
            return 0

        def mark_module_status(self, *, module, status):
            pass

        def release_module_paths(self, *, module):
            seen["released_modules"].append(module)

        def close(self):
            pass

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            [
                "silver/category=event_mapping/module=administration/",
                "silver/category=event_mapping/module=folders/",
            ]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [SimpleNamespace(status="succeeded", retained_count=0)],
        ),
    )

    coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping", "module": "folders"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="local",
            batch_size=25,
            excluded_modules=("folders",),
            selection_mode="all_eligible_filtered",
        ),
        on_outcomes=lambda *_args: None,
    )

    assert seen["populated_modules"] == ["folders"]
    assert seen["released_modules"] == ["folders"]


def test_run_compact_silver_streaming_all_excluded_fails_before_recursive_listing(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"closed": False}

    class FakeQueue:
        runtime = SimpleNamespace(memory_limit_setting="4096MiB")

        def replace_module_manifest(self, *, module_prefixes):
            return [
                SimpleNamespace(
                    module="containers",
                    relative_prefix="silver/category=event_mapping/module=containers/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="folders",
                    relative_prefix="silver/category=event_mapping/module=folders/",
                    status="pending",
                ),
            ]

        def populate_from_discovery(self, **kwargs):
            pytest.fail("recursive module path discovery must not run")

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            [
                "silver/category=event_mapping/module=containers/",
                "silver/category=event_mapping/module=folders/",
            ]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: pytest.fail("queue dispatch must not run"),
    )

    with pytest.raises(
        ValueError,
        match="All available Compact SILVER modules were excluded; nothing remains to compact",
    ):
        coordinator.run_compact_silver_streaming(
            coordinator.CompactRunConfig(
                project_key="P",
                folder_lookup="partitioned_data",
                relative_prefix="silver/category=event_mapping/",
                partition_filters={"category": "event_mapping"},
                minimum_age_days=3,
                normalize_silver_mode=False,
                param_set={},
                execution_environment="local",
                batch_size=25,
                excluded_modules=("containers", "folders"),
                selection_mode="all_eligible_filtered",
            ),
            on_outcomes=lambda *_args: None,
        )

    assert seen["closed"] is True


def test_run_compact_silver_streaming_marks_retained_failures_without_retry(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"status_updates": []}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")

        def replace_module_manifest(self, *, module_prefixes):
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                )
            ]

        def populate_from_discovery(self, **kwargs):
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            if seen.get("served"):
                return SimpleNamespace(selected_partitions=[])
            seen["served"] = True
            return SimpleNamespace(selected_partitions=[_selected_partition("23")])

        def mark_partition_status(self, *, partition, status):
            seen["status_updates"].append(status)

        def remaining_pending_partition_count(self):
            return max(0, 1 - len(seen["status_updates"]))

        def mark_module_status(self, *, module, status):
            seen.setdefault("module_status_updates", []).append(status)

        def release_module_paths(self, *, module):
            seen.setdefault("released_modules", []).append(module)

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            ["silver/category=event_mapping/module=administration/"]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [
                SimpleNamespace(
                    status="verification_failed_cleaned",
                    retained_count=2,
                    day_scope="2026/08/23",
                )
            ],
        ),
    )

    coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="local",
            batch_size=25,
            selection_mode="all_eligible_filtered",
        ),
        on_outcomes=lambda *_args: None,
    )

    assert seen["status_updates"] == ["retained"]
    assert seen["released_modules"] == ["administration"]
    assert seen["closed"] is True


def test_run_compact_silver_streaming_fails_clearly_on_partition_outcome_length_mismatch(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"closed": False}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")

        def replace_module_manifest(self, *, module_prefixes):
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                )
            ]

        def populate_from_discovery(self, **kwargs):
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=2,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            if seen.get("served"):
                return SimpleNamespace(selected_partitions=[])
            seen["served"] = True
            return SimpleNamespace(
                selected_partitions=[
                    _selected_partition("23"),
                    _selected_partition("22"),
                ]
            )

        def mark_partition_status(self, *, partition, status):
            raise AssertionError("status update must not occur after length mismatch")

        def remaining_pending_partition_count(self):
            return 2

        def mark_module_status(self, *, module, status):
            pass

        def release_module_paths(self, *, module):
            pass

        def close(self):
            seen["closed"] = True

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            ["silver/category=event_mapping/module=administration/"]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [
                SimpleNamespace(
                    status="succeeded", retained_count=0, day_scope="2026/08/23"
                )
            ],
        ),
    )

    with pytest.raises(
        ValueError, match="mismatched partition/outcome counts: partitions=2 outcomes=1"
    ):
        coordinator.run_compact_silver_streaming(
            coordinator.CompactRunConfig(
                project_key="P",
                folder_lookup="partitioned_data",
                relative_prefix="silver/category=event_mapping/",
                partition_filters={"category": "event_mapping"},
                minimum_age_days=3,
                normalize_silver_mode=False,
                param_set={},
                execution_environment="local",
                batch_size=25,
                selection_mode="all_eligible_filtered",
            ),
            on_outcomes=lambda *_args: None,
        )

    assert seen["closed"] is True


def test_run_compact_silver_streaming_drains_and_releases_modules_sequentially(
    monkeypatch,
):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    events = []

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")
            self.calls_by_module = {"administration": 0, "containers": 0}
            self.current_module = None
            self.released = set()

        def replace_module_manifest(self, *, module_prefixes):
            events.append(("manifest", tuple(module_prefixes)))
            return [
                SimpleNamespace(
                    module="administration",
                    relative_prefix="silver/category=event_mapping/module=administration/",
                    status="pending",
                ),
                SimpleNamespace(
                    module="containers",
                    relative_prefix="silver/category=event_mapping/module=containers/",
                    status="pending",
                ),
            ]

        def populate_from_discovery(self, **kwargs):
            module = kwargs["partition_filters"]["module"]
            self.current_module = module
            events.append(("populate", module, tuple(sorted(self.released))))
            return SimpleNamespace(
                total_matched_paths=1,
                filtered_matching_paths=1,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=1,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            module = self.current_module
            self.calls_by_module[module] += 1
            if self.calls_by_module[module] == 1:
                return SimpleNamespace(
                    selected_partitions=[_selected_partition("23", module=module)]
                )
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            events.append(("partition_status", partition.module, status))

        def remaining_pending_partition_count(self):
            return 0

        def mark_module_status(self, *, module, status):
            events.append(("module_status", module, status))

        def release_module_paths(self, *, module):
            events.append(("release", module))
            self.released.add(module)

        def close(self):
            events.append(("close",))

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(
            [
                "silver/category=event_mapping/module=administration/",
                "silver/category=event_mapping/module=containers/",
            ]
        ),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="local",
            resolution_source="local_preset",
            python_visible_cpu_count=8,
            configured_cores=2,
            parallel_enabled=False,
            resolved_n_jobs=1,
            partition_cap=2,
        ),
    )
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [
                SimpleNamespace(
                    status="succeeded", retained_count=0, day_scope="2026/08/23"
                )
            ],
        ),
    )

    result = coordinator.run_compact_silver_streaming(
        coordinator.CompactRunConfig(
            project_key="P",
            folder_lookup="partitioned_data",
            relative_prefix="silver/category=event_mapping/",
            partition_filters={"category": "event_mapping"},
            minimum_age_days=3,
            normalize_silver_mode=False,
            param_set={},
            execution_environment="local",
            batch_size=25,
            selection_mode="all_eligible_filtered",
        ),
        on_outcomes=lambda *_args: None,
    )

    assert events.index(("release", "administration")) < events.index(
        ("populate", "containers", ("administration",))
    )
    assert result.queue_summary.eligible_partition_count == 2
    assert events[-1] == ("close",)


def test_streaming_batch_logs_are_bounded_path_free_and_rss_optional(monkeypatch, caplog):
    storage_ctx = SimpleNamespace(connection_type="EC2", folder_id="folder")
    seen = {"status_updates": []}

    class FakeQueue:
        def __init__(self):
            self.runtime = SimpleNamespace(memory_limit_setting="4096MiB")
            self.calls = 0

        def replace_module_manifest(self, *, module_prefixes):
            return [
                SimpleNamespace(
                    module="folders",
                    relative_prefix="silver/category=event_mapping/module=folders/",
                    status="pending",
                )
            ]

        def populate_from_discovery(self, **kwargs):
            return SimpleNamespace(
                total_matched_paths=2,
                filtered_matching_paths=2,
                skipped_compact_outputs=0,
                excluded_recent_paths=0,
                eligible_paths=2,
                eligible_partition_count=1,
                cutoff_date=date(2026, 8, 24),
                minimum_age_days=3,
            )

        def next_partition_batch(self, *, batch_size):
            self.calls += 1
            if self.calls == 1:
                return SimpleNamespace(
                    selected_partitions=[
                        _selected_partition("23", module="folders")
                    ]
                )
            return SimpleNamespace(selected_partitions=[])

        def mark_partition_status(self, *, partition, status):
            seen["status_updates"].append(status)

        def remaining_pending_partition_count(self):
            return max(0, 1 - len(seen["status_updates"]))

        def mark_module_status(self, *, module, status):
            pass

        def release_module_paths(self, *, module):
            pass

        def close(self):
            pass

    monkeypatch.setattr(
        coordinator, "build_storage_context", lambda **kwargs: storage_ctx
    )
    monkeypatch.setattr(
        coordinator,
        "iter_managed_folder_child_prefixes",
        lambda *args, **kwargs: iter(["silver/category=event_mapping/module=folders/"]),
    )
    monkeypatch.setattr(
        coordinator.CompactSilverQueue, "create", classmethod(lambda cls: FakeQueue())
    )
    monkeypatch.setattr(
        coordinator,
        "resolve_worker_resolution",
        lambda **kwargs: coordinator.WorkerResolution(
            execution_environment="container",
            resolution_source="container_auto_capped",
            python_visible_cpu_count=8,
            configured_cores=None,
            parallel_enabled=True,
            resolved_n_jobs=1,
            partition_cap=1,
        ),
    )
    monkeypatch.setattr(coordinator, "_process_rss_mb", lambda: None)
    monkeypatch.setattr(
        coordinator,
        "run_partition_jobs",
        lambda **kwargs: (
            "sequential",
            [SimpleNamespace(status="succeeded", retained_count=0)],
        ),
    )

    with caplog.at_level("INFO", logger=coordinator.__name__):
        coordinator.run_compact_silver_streaming(
            coordinator.CompactRunConfig(
                project_key="P",
                folder_lookup="partitioned_data",
                relative_prefix="silver/category=event_mapping/",
                partition_filters={"category": "event_mapping"},
                minimum_age_days=3,
                normalize_silver_mode=False,
                param_set={},
                execution_environment="container",
                batch_size=25,
                selection_mode="all_eligible_filtered",
            ),
            on_outcomes=lambda *_args: None,
        )

    batch_records = [
        record for record in caplog.records if "Compact SILVER batch" in record.message
    ]
    assert len(batch_records) == 2
    messages = "\n".join(record.message for record in batch_records)
    assert "module=folders" in messages
    assert "batch_sequence=1" in messages
    assert "partition_count=1" in messages
    assert "module_partitions_completed=0" in messages
    assert "module_partitions_completed=1" in messages
    assert "source_file_count=2" in messages
    assert "elapsed_seconds=" in messages
    assert "rss_mb=None" in messages
    assert "source-a.parquet" not in messages
    assert "source-b.parquet" not in messages
    assert "/silver/" not in messages
