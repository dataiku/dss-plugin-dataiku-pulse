from __future__ import annotations

import importlib
import importlib.util
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from dataikuapi.utils import DataikuException


ROOT = Path(__file__).resolve().parents[2]


class LocalClient:
    def __init__(self, raw=None, external="https://worker.example", discovery_error=None):
        self.raw = {"nodeId": "design"} if raw is None else raw
        self.external = external
        self.discovery_error = discovery_error
        self.discovery_calls = 0
        self.legacy_calls = 0

    def get_instance_info(self):
        self.legacy_calls += 1
        return SimpleNamespace(raw=self.raw)

    def get_general_settings(self):
        self.discovery_calls += 1
        if self.discovery_error:
            raise self.discovery_error
        return SimpleNamespace(get_raw=lambda: {"studioExternalUrl": self.external, "secret": "secret-value"})

    def get_project(self, key):
        return SimpleNamespace(key=key)


def worker(url="https://worker.example", name="Worker-A", policy="new"):
    return {"worker_url": url, "worker_name": name, "worker_naming_convention": policy}


def load_runnable(name):
    spec = importlib.util.spec_from_file_location(f"worker_identity_{name}", ROOT / "python-runnables" / f"data-gather-{name}" / "runnable.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def project_modules(monkeypatch):
    dss_module = types.ModuleType("dataikuapi.dss")
    project_module = types.ModuleType("dataikuapi.dss.project")
    project_module.DSSProject = type("DSSProject", (), {})
    monkeypatch.setitem(sys.modules, "dataikuapi.dss", dss_module)
    monkeypatch.setitem(sys.modules, "dataikuapi.dss.project", project_module)
    collect_module = importlib.import_module("data_collection.data_collection.collect_all_projects")
    return load_runnable("project"), collect_module, importlib.import_module("data_collection.data_collection.collect_project")


def configure_context(monkeypatch, module, client, params):
    ctx = SimpleNamespace(param_set=params, local_client=client, remote_client=object())
    monkeypatch.setattr(module, "build_context", lambda **kwargs: ctx)
    monkeypatch.setattr(module, "ensure_output_folder", lambda **kwargs: object())
    real_resolver = module.resolve_instance_identity
    calls = []

    def resolve_once(local_client, workers):
        calls.append((local_client, workers))
        return real_resolver(local_client, workers)

    monkeypatch.setattr(module, "resolve_instance_identity", resolve_once)
    return calls


def setup_instance(monkeypatch, module, client, params):
    calls = configure_context(monkeypatch, module, client, params)
    monkeypatch.setattr(module, "get_noarg_list_methods", lambda obj: {"list_users": lambda: []} if obj is client else {})
    monkeypatch.setattr(module, "get_custom_instance_methods", lambda obj: {"get_licensing_status": lambda: {"base": {}}})
    monkeypatch.setattr(module, "load_exclusions", lambda name: SimpleNamespace(excluded_methods=[]))
    monkeypatch.setattr(module, "load_inclusions", lambda name: [])
    captured = []

    def collect(**kwargs):
        captured.append(kwargs)
        return module.MethodCollectResult(kwargs["method_name"], "instance", "silver_written", 1, 1, 0)

    monkeypatch.setattr(module, "collect_method_output", collect)
    monkeypatch.setattr(module, "normalize_silver", lambda **kwargs: pd.DataFrame([{"instance_name": kwargs["instance_name"]}]))
    monkeypatch.setattr(module, "check_silver_dq", lambda frame: SimpleNamespace(ok=True))
    uploads = []
    monkeypatch.setattr(module, "upload_json_gzip", lambda **kwargs: uploads.append(kwargs))
    monkeypatch.setattr(module, "upload_parquet", lambda **kwargs: uploads.append(kwargs))
    return calls, captured, uploads


@pytest.mark.parametrize("workers", [None, [worker(policy="legacy")]])
def test_instance_legacy_and_missing_workers(monkeypatch, workers):
    module = load_runnable("instance")
    client = LocalClient()
    params = {"pulse_worker_key": "P"}
    if workers is not None:
        params["worker_hosts"] = workers
    calls, captured, uploads = setup_instance(monkeypatch, module, client, params)
    result = module.MyRunnable("P", {}, {}).run(None)
    assert len(calls) == 1 and client.discovery_calls == 0 and client.legacy_calls == 1
    assert captured[0]["context"].instance_name == "design"
    assert all("instance_name=design" in str(item["output_path"]) for item in uploads)
    assert next(row for row in result.records if row[0] == "instance_identity")[1:] == ["design", "summary", "info", "method=legacy; fallback_reason="]


def test_instance_new_reaches_method_and_license_outputs(monkeypatch):
    module = load_runnable("instance")
    client = LocalClient(raw={})
    calls, captured, uploads = setup_instance(monkeypatch, module, client, {"pulse_worker_key": "P", "worker_hosts": [worker()]})
    result = module.MyRunnable("P", {}, {}).run(None)
    assert len(calls) == 1 and client.discovery_calls == 1 and client.legacy_calls == 0
    assert captured[0]["context"].instance_name == "Worker-A"
    assert all("instance_name=Worker-A" in str(item["output_path"]) for item in uploads)
    assert all(item["df"].iloc[0]["instance_name"] == "Worker-A" for item in uploads if "df" in item)
    assert "worker-name-external-match" in next(row for row in result.records if row[0] == "instance_identity")[4]


@pytest.mark.parametrize("kind", ["instance", "project"])
@pytest.mark.parametrize("bad_workers", [{}, [worker(policy="invalid")]])
def test_invalid_configuration_fails_before_output(monkeypatch, project_modules, kind, bad_workers):
    module = load_runnable("instance") if kind == "instance" else project_modules[0]
    client = LocalClient()
    calls = configure_context(monkeypatch, module, client, {"worker_hosts": bad_workers})
    monkeypatch.setattr(module, "ensure_output_folder", lambda **kwargs: pytest.fail("output must not be touched"))
    with pytest.raises(ValueError):
        module.MyRunnable("P", {}, {}).run(None)
    assert len(calls) == 1


@pytest.mark.parametrize("kind", ["instance", "project"])
def test_falsey_legacy_identity_fails_before_output(monkeypatch, project_modules, kind):
    module = load_runnable("instance") if kind == "instance" else project_modules[0]
    configure_context(monkeypatch, module, LocalClient(raw={}), {})
    monkeypatch.setattr(module, "ensure_output_folder", lambda **kwargs: pytest.fail("output must not be touched"))
    with pytest.raises(ValueError, match="Could not determine instance_name"):
        module.MyRunnable("P", {}, {}).run(None)


@pytest.mark.parametrize("parallel", [False, True])
def test_project_new_identity_across_batches_and_contexts(monkeypatch, project_modules, parallel):
    module, collect_module, project_module = project_modules
    client = LocalClient(raw={})
    params = {"worker_hosts": [worker()], "do_parallel": parallel, "cores": 2, "batch_size": 2}
    calls = configure_context(monkeypatch, module, client, params)
    monkeypatch.setattr(module.MyRunnable, "_read_projects_delta", lambda self, client: pd.Timestamp("2026-01-01", tz="UTC"))
    monkeypatch.setattr(module.MyRunnable, "_resolve_project_keys", lambda self, client, since: ["A", "B", "C"])
    updates = []
    monkeypatch.setattr(module.MyRunnable, "_update_projects_delta", lambda self, client, value: updates.append(value))
    monkeypatch.setattr(project_module, "get_noarg_list_methods", lambda project: {"list_items": lambda: []})
    monkeypatch.setattr(project_module, "load_exclusions", lambda name: SimpleNamespace(excluded_methods=[]))
    captured = []

    def collect(**kwargs):
        captured.append(kwargs)
        return project_module.MethodCollectResult("list_items", "project", "silver_written", 1, 1, 0)

    monkeypatch.setattr(project_module, "collect_method_output", collect)
    monkeypatch.setattr(collect_module, "get_instance_name", lambda client: pytest.fail("second lookup"))
    result = module.MyRunnable("P", {}, {"pulse_primary": params}).run(None)
    assert len(calls) == 1 and client.discovery_calls == 1 and client.legacy_calls == 0
    assert len(captured) == 3 and {item["context"].project_key for item in captured} == {"A", "B", "C"}
    assert all(item["context"].instance_name == "Worker-A" for item in captured)
    assert all("instance_name=Worker-A" in str(item["layout"].project_data_path("raw", "list_items", item["context"].instance_name, item["run_date"], item["file_key"], "json.gz")) for item in captured)
    assert len(updates) == 1
    assert next(row for row in result.records if row[0] == "projects_collected")[1] == "3"


@pytest.mark.parametrize("workers,external,error,method,status", [
    (None, "https://worker.example", None, "legacy", "info"),
    ([worker(policy="legacy"), worker(url="https://other")], "https://worker.example", None, "matched-legacy", "info"),
    ([worker()], "https://unmatched", None, "legacy-fallback", "warning"),
    ([worker()], "https://worker.example", DataikuException("secret-value"), "legacy-fallback", "warning"),
])
def test_project_legacy_mixed_and_fallback_summary(monkeypatch, project_modules, caplog, workers, external, error, method, status):
    module, collect_module, _ = project_modules
    client = LocalClient(external=external, discovery_error=error)
    params = {} if workers is None else {"worker_hosts": workers}
    calls = configure_context(monkeypatch, module, client, params)
    monkeypatch.setattr(module.MyRunnable, "_read_projects_delta", lambda self, client: pd.Timestamp("2026-01-01", tz="UTC"))
    monkeypatch.setattr(module.MyRunnable, "_resolve_project_keys", lambda self, client, since: [])
    monkeypatch.setattr(module.MyRunnable, "_update_projects_delta", lambda self, client, value: None)
    monkeypatch.setattr(collect_module, "get_instance_name", lambda client: pytest.fail("second lookup"))
    result = module.MyRunnable("P", {}, {}).run(None)
    row = next(row for row in result.records if row[0] == "instance_identity")
    assert row[1] == "design" and row[3] == status and f"method={method}" in row[4]
    assert len(calls) == 1 and client.legacy_calls == 1
    assert client.discovery_calls == (0 if workers is None else 1)
    assert "secret-value" not in caplog.text and "secret-value" not in str(result.records)
    if status == "warning":
        assert "fallback_reason=" in row[4] and "legacy-fallback" in caplog.text


def test_direct_project_collection_identity_contract(monkeypatch, project_modules, tmp_path):
    _, collect_module, _ = project_modules
    client = LocalClient()
    monkeypatch.setattr(collect_module, "collect_project_list_methods", lambda **kwargs: SimpleNamespace(identity=kwargs["instance_name"]))
    def run(**kwargs):
        return collect_module.collect_all_projects(client=client, output_base_dir=tmp_path, project_keys=["A"], **kwargs)
    assert run().per_project["A"].identity == "design"
    assert run(instance_name="Explicit").per_project["A"].identity == "Explicit"
    assert client.legacy_calls == 1
    with pytest.raises(ValueError, match="Could not determine instance_name"):
        run(instance_name="")
    assert client.legacy_calls == 1
    client.raw = {}
    with pytest.raises(ValueError, match="Could not determine instance_name"):
        run()


def test_project_selection_retains_delta_filter(project_modules):
    module, _, _ = project_modules
    runnable = module.MyRunnable("P", {}, {})
    client = SimpleNamespace(list_projects=lambda: [
        {"projectKey": "OLD", "versionTag": {"lastModifiedOn": "2025-01-01T00:00:00Z"}},
        {"projectKey": "NEW", "versionTag": {"lastModifiedOn": "2026-02-01T00:00:00Z"}},
        {"projectKey": "UNKNOWN"},
    ])
    assert runnable._resolve_project_keys(client, since=pd.Timestamp("2026-01-01", tz="UTC")) == ["NEW", "UNKNOWN"]


@pytest.mark.parametrize("mode", ["success", "dq_failure", "call_failure"])
def test_instance_new_identity_reaches_existing_method_output_paths(monkeypatch, mode):
    import data_collection.method_rules as rules

    module = load_runnable("instance")
    client = LocalClient(raw={})
    calls, _, _ = setup_instance(monkeypatch, module, client, {"pulse_worker_key": "P", "worker_hosts": [worker()]})
    monkeypatch.setattr(module, "collect_method_output", rules.collect_method_output)
    monkeypatch.setattr(module, "get_custom_instance_methods", lambda client: {})
    if mode == "call_failure":
        def fail():
            raise ValueError("method failed")
        monkeypatch.setattr(module, "get_noarg_list_methods", lambda obj: {"list_users": fail} if obj is client else {})
    monkeypatch.setattr(rules, "load_method_rules", lambda scope: {})
    monkeypatch.setattr(rules, "normalize_silver", lambda **kwargs: pd.DataFrame([{"instance_name": kwargs["instance_name"]}]))
    monkeypatch.setattr(rules, "check_silver_dq", lambda frame: SimpleNamespace(ok=mode != "dq_failure", errors=["dq"]))
    outputs = []
    monkeypatch.setattr(rules, "upload_json_gzip", lambda **kwargs: outputs.append(kwargs))
    monkeypatch.setattr(rules, "upload_json", lambda **kwargs: outputs.append(kwargs))
    monkeypatch.setattr(rules, "upload_parquet", lambda **kwargs: outputs.append(kwargs))
    if mode != "call_failure":
        monkeypatch.setattr(module, "get_noarg_list_methods", lambda obj: {"list_users": lambda: [{"value": 1}]} if obj is client else {})
    result = module.MyRunnable("P", {}, {}).run(None)
    assert len(calls) == 1
    assert outputs and all("instance_name=Worker-A" in str(item["output_path"]) for item in outputs)
    method_row = next(row for row in result.records if row[0] == "list_users")
    assert method_row[3] == {"success": "silver_written", "dq_failure": "silver_failed_dq", "call_failure": "call_failed"}[mode]
    artifacts = {str(item["output_path"]).split("/")[1] + ":" + item["output_path"].name: item for item in outputs}
    if mode == "success":
        assert set(artifacts) == {"raw:instance.json.gz", "silver:instance.parquet"}
        assert artifacts["raw:instance.json.gz"]["payload"] == [{"value": 1}]
        assert artifacts["silver:instance.parquet"]["df"].iloc[0]["instance_name"] == "Worker-A"
    elif mode == "dq_failure":
        assert set(artifacts) == {"raw:instance.json.gz", "silver_fail:instance.parquet", "silver_fail:instance.dq.json"}
        assert artifacts["raw:instance.json.gz"]["payload"] == [{"value": 1}]
        assert artifacts["silver_fail:instance.parquet"]["df"].iloc[0]["instance_name"] == "Worker-A"
        reason = artifacts["silver_fail:instance.dq.json"]["payload"]
        assert reason["instance_name"] == "Worker-A" and reason["dq_errors"] == ["dq"]
    else:
        assert set(artifacts) == {"raw_errors:instance.json", "silver:instance.parquet"}
        error = artifacts["raw_errors:instance.json"]["payload"]
        assert error["instance_name"] == "Worker-A" and error["error"] == "ValueError('method failed')"
        error_output = artifacts["silver:instance.parquet"]
        assert error_output["write_empty"] is True
        assert error_output["df"].iloc[0]["instance_name"] == "Worker-A"
        assert error_output["df"].iloc[0]["__error__"] == "ValueError('method failed')"
        assert "ValueError('method failed')" in method_row[4]
    assert next(row for row in result.records if row[0] == "instance_identity")[1] == "Worker-A"
