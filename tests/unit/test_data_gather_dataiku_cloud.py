from __future__ import annotations

import copy
import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from dataikuapi.utils import DataikuException


RUNNABLE_DIR = Path(__file__).resolve().parents[2] / "python-runnables" / "data-gather-dataiku-cloud"


@pytest.fixture
def module():
    spec = importlib.util.spec_from_file_location("data_gather_cloud_setup", RUNNABLE_DIR / "runnable.py")
    loaded = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = loaded
    spec.loader.exec_module(loaded)
    return loaded


class FakeDataset:
    def __init__(self, settings, failure=None):
        self.settings = settings
        self.failure = failure
        self.autodetect_calls = 0
        self.save_calls = 0

    def get_settings(self):
        return SimpleNamespace(get_raw=lambda: self.settings)

    def autodetect_settings(self, infer_storage_types=False):
        self.autodetect_calls += 1
        if self.failure == "autodetect":
            raise DataikuException("detection denied")
        return self

    def save(self):
        self.save_calls += 1
        if self.failure == "save":
            raise DataikuException("save denied")


class FakeProject:
    def __init__(self, existing=False, settings=None, failure=None):
        self.variables = {"standard": {"other": "keep", "projects_delta": "unchanged"}, "local": {"other": "local"}, "extra": 3}
        self.dataset = FakeDataset(settings or {"type": "S3", "params": {"connection": "dku-audit-log", "path": "/audit-logs/team/${pulse_audit_date}/"}, "formatParams": {"preserve": True}}, failure)
        self.existing = existing
        self.failure = failure
        self.updates = []
        self.creations = []
        self.events = []

    def list_datasets(self, as_type="listitems", include_shared=False, tags=None):
        if self.failure == "list":
            raise DataikuException("cannot list")
        return [{"name": "dku-audit-log"}] if self.existing else []

    def get_dataset(self, dataset_name):
        assert dataset_name == "dku-audit-log"
        return self.dataset

    def get_variables(self):
        return self.variables

    def set_variables(self, obj):
        self.events.append("variables")
        self.updates.append(copy.deepcopy(obj))
        if self.failure == "variable":
            raise DataikuException("cannot set")
        self.variables = obj

    def create_dataset(self, dataset_name, type, params=None, formatType=None, formatParams=None):
        self.events.append("create")
        self.creations.append((dataset_name, type, params, formatType, formatParams))
        if self.failure == "create":
            raise DataikuException("cannot create")
        return self.dataset


class FakeClient:
    def __init__(self, project, *, connections=None, failure=None, raw=None, external="https://worker.example"):
        self.project = project
        self.connections = {"dku-audit-log": object()} if connections is None else connections
        self.failure = failure
        self.raw = {"nodeId": "design"} if raw is None else raw
        self.external = external
        self.legacy_calls = 0
        self.discovery_calls = 0
        self.project_keys = []

    def get_instance_info(self):
        self.legacy_calls += 1
        return SimpleNamespace(raw=self.raw)

    def get_general_settings(self):
        self.discovery_calls += 1
        if self.failure == "discovery":
            raise DataikuException("denied")
        return SimpleNamespace(get_raw=lambda: {"studioExternalUrl": self.external})

    def list_connections(self, as_type="dictitems"):
        if self.failure == "connections":
            raise DataikuException("not allowed")
        return self.connections

    def get_project(self, project_key):
        self.project_keys.append(project_key)
        return self.project


def run_setup(monkeypatch, module, project=None, client=None, config=None, params=None):
    project = project or FakeProject()
    client = client or FakeClient(project)
    monkeypatch.setattr(module.dataiku, "api_client", lambda: client)
    runnable = module.MyRunnable("EXECUTING_PROJECT", config or {}, {"pulse_primary": params or {}})
    return runnable.run(None), project, client


def test_new_dataset_creation_uses_exact_params_and_preserves_variables(monkeypatch, module):
    result, project, client = run_setup(monkeypatch, module, config={"use_specific_date": True, "specific_date": "2024-02-29"})
    assert client.project_keys == ["EXECUTING_PROJECT"] and client.legacy_calls == 1 and client.discovery_calls == 0
    assert project.events == ["variables", "create"]
    assert project.creations == [("dku-audit-log", "S3", {"connection": "dku-audit-log", "path": "/audit-logs/design/${pulse_audit_date}"}, None, None)]
    assert project.dataset.autodetect_calls == project.dataset.save_calls == 1
    assert project.variables == {"standard": {"other": "keep", "projects_delta": "unchanged", "pulse_audit_date": "2024/02/29"}, "local": {"other": "local"}, "extra": 3}
    records = dict(result.records)
    assert records["outcome"] == "SETUP ONLY, NOT PUBLISHED"
    assert records["project"] == "EXECUTING_PROJECT" and records["dataset"] == "dku-audit-log: created"
    assert records["identity"] == "design" and records["identity_method"] == "legacy"
    assert records["date_variable"] == "standard.pulse_audit_date=2024/02/29"


@pytest.mark.parametrize(("today", "expected"), [(date(2026, 1, 1), "2025-12-31"), (date(2024, 3, 1), "2024-02-29")])
def test_server_local_yesterday_ignores_stale_date(monkeypatch, module, today, expected):
    class FixedDate(date):
        @classmethod
        def today(cls):
            return today
    monkeypatch.setattr(module, "date", FixedDate)
    result, _, _ = run_setup(monkeypatch, module, config={"use_specific_date": False, "specific_date": "invalid"})
    assert dict(result.records)["source_date"] == expected
    assert dict(result.records)["date_mode"] == "server-local yesterday"


@pytest.mark.parametrize("value", [None, "", "2026-02-29", "2026-2-01", "2026-01-01T00:00:00Z", 123])
def test_bad_date_fails_before_api_or_writes(monkeypatch, module, value):
    monkeypatch.setattr(module.dataiku, "api_client", lambda: pytest.fail("unexpected client"))
    with pytest.raises(RuntimeError, match="configuration") as error:
        module.MyRunnable("P", {"use_specific_date": True, "specific_date": value}, {"pulse_primary": {}}).run(None)
    assert isinstance(error.value.__cause__, ValueError)


@pytest.mark.parametrize("failure", ["connections", "missing"])
def test_missing_connection_and_api_failure_are_distinct(monkeypatch, module, failure):
    project = FakeProject()
    client = FakeClient(project, connections={} if failure == "missing" else None, failure=failure)
    with pytest.raises(RuntimeError, match="connection check") as error:
        run_setup(monkeypatch, module, project, client)
    assert isinstance(error.value.__cause__, ValueError if failure == "missing" else DataikuException)
    if failure == "missing":
        assert "Connection dku-audit-log is missing" in str(error.value)
    assert not project.updates and not project.creations and not client.project_keys


def test_existing_dataset_is_unmodified_and_prefix_preserved(monkeypatch, module):
    project = FakeProject(existing=True)
    original = copy.deepcopy(project.dataset.settings)
    result, _, _ = run_setup(monkeypatch, module, project)
    assert project.dataset.settings == original
    assert not project.creations and project.dataset.autodetect_calls == project.dataset.save_calls == 0
    assert dict(result.records)["dataset"] == "dku-audit-log: reused"


@pytest.mark.parametrize("settings", [
    {"type": "Filesystem", "params": {"connection": "dku-audit-log", "path": "/audit/${pulse_audit_date}"}},
    {"type": "S3", "params": {"connection": "other", "path": "/audit/${pulse_audit_date}"}},
    {"type": "S3", "params": {"connection": "dku-audit-log", "path": "/audit/2026/01/01"}},
    {"type": "S3", "params": {"connection": "dku-audit-log", "path": "/audit/${different_date}"}},
    {"type": "S3", "params": {"connection": "dku-audit-log", "path": "/audit/${pulse_audit_date}/00/logs"}},
])
def test_incompatible_existing_dataset_fails_before_variable_write(monkeypatch, module, settings):
    project = FakeProject(existing=True, settings=settings)
    with pytest.raises(RuntimeError, match="dataset inspection") as error:
        run_setup(monkeypatch, module, project)
    assert "manually" in str(error.value.__cause__)
    assert "manually" in str(error.value)
    assert not project.updates and not project.creations and project.dataset.settings == settings


def test_local_variable_shadow_rejected(monkeypatch, module):
    project = FakeProject()
    project.variables["local"]["pulse_audit_date"] = "old"
    with pytest.raises(RuntimeError, match="variable inspection") as error:
        run_setup(monkeypatch, module, project)
    assert "shadow" in str(error.value.__cause__)
    assert not project.updates and not project.creations


@pytest.mark.parametrize(("failure", "stage", "variable", "dataset"), [
    ("list", "dataset inspection", "unchanged", "unchanged"),
    ("variable", "date variable update", "update attempted; outcome unknown", "unchanged"),
    ("create", "dataset creation", "updated", "creation attempted; outcome unknown"),
    ("autodetect", "dataset autodetection", "updated", "created"),
    ("save", "dataset settings save", "updated", "created"),
])
def test_partial_failures_report_setup_state(monkeypatch, module, failure, stage, variable, dataset):
    project = FakeProject(failure=failure)
    with pytest.raises(RuntimeError, match=stage) as error:
        run_setup(monkeypatch, module, project)
    assert f"date variable {variable}" in str(error.value)
    assert f"dataset {dataset}" in str(error.value)
    assert isinstance(error.value.__cause__, DataikuException)


@pytest.mark.parametrize(("failure", "expected_method"), [(None, "worker-name-external-match"), ("discovery", "legacy-fallback")])
def test_resolver_integration_once_and_fallback(monkeypatch, module, failure, expected_method):
    project = FakeProject()
    client = FakeClient(project, failure=failure)
    params = {"worker_hosts": [{"worker_name": "Cloud-A", "worker_url": "https://worker.example", "worker_naming_convention": "new"}]}
    result, _, _ = run_setup(monkeypatch, module, project, client, params=params)
    records = dict(result.records)
    assert client.discovery_calls == 1
    assert records["identity_method"] == expected_method
    assert records["identity"] == ("design" if failure else "Cloud-A")
    assert bool(records["identity_fallback_reason"]) == bool(failure)


def test_descriptor_exposes_setup_and_date_controls(module):
    descriptor = json.loads((RUNNABLE_DIR / "runnable.json").read_text())
    params = {item["name"]: item for item in descriptor["params"]}
    assert set(params) == {"pulse_primary", "use_specific_date", "specific_date"}
    assert params["pulse_primary"]["parameterSetId"] == "params-dashboard-instance" and params["pulse_primary"]["mandatory"]
    assert params["use_specific_date"]["type"] == "BOOLEAN" and params["use_specific_date"]["defaultValue"] is False
    assert params["specific_date"]["type"] == "DATE_ONLY" and params["specific_date"]["visibilityCondition"] == "model.use_specific_date"
    assert descriptor["resultType"] == "RESULT_TABLE" and descriptor["permissions"] == ["ADMIN"]


@pytest.mark.parametrize(("config", "preset"), [([], {"pulse_primary": {}}), ({}, {"pulse_primary": []}), ({"use_specific_date": "false"}, {"pulse_primary": {}})])
def test_invalid_configuration_fails_before_client(monkeypatch, module, config, preset):
    monkeypatch.setattr(module.dataiku, "api_client", lambda: pytest.fail("unexpected client"))
    with pytest.raises(RuntimeError, match="configuration"):
        module.MyRunnable("P", config, preset).run(None)


def test_falsey_identity_stops_before_project_or_writes(monkeypatch, module):
    project = FakeProject()
    client = FakeClient(project, raw={})
    with pytest.raises(RuntimeError, match="Could not determine instance_name"):
        run_setup(monkeypatch, module, project, client)
    assert not client.project_keys and not project.updates and not project.creations


def test_invalid_identity_policy_stops_before_project_or_writes(monkeypatch, module):
    project = FakeProject()
    client = FakeClient(project)
    params = {"worker_hosts": [{"worker_naming_convention": "invalid"}]}
    with pytest.raises(RuntimeError, match="local identity") as error:
        run_setup(monkeypatch, module, project, client, params=params)
    assert isinstance(error.value.__cause__, ValueError)
    assert not client.project_keys and not project.updates and not project.creations


def test_unchanged_date_does_not_rewrite_variables(monkeypatch, module):
    project = FakeProject(existing=True)
    project.variables["standard"]["pulse_audit_date"] = "2024/02/29"
    result, _, _ = run_setup(monkeypatch, module, project, config={"use_specific_date": True, "specific_date": "2024-02-29"})
    assert not project.updates and not project.creations
    assert dict(result.records)["date_variable"] == "standard.pulse_audit_date=2024/02/29"
