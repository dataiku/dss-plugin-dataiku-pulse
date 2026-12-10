from __future__ import annotations

import copy
import importlib
from types import SimpleNamespace

import pytest
from dataikuapi.utils import DataikuException
from requests.exceptions import ConnectionError, Timeout

from data_collection.data_collection.instance import (
    get_instance_name,
    resolve_instance_identity,
)


class FakeClient:
    def __init__(self, raw=None, external="https://worker.example", discovery_error=None, legacy_error=None):
        self.raw = {} if raw is None else raw
        self.external = external
        self.discovery_error = discovery_error
        self.legacy_error = legacy_error
        self.discovery_calls = 0
        self.legacy_calls = 0

    def get_instance_info(self):
        self.legacy_calls += 1
        if self.legacy_error is not None:
            raise self.legacy_error
        return SimpleNamespace(raw=self.raw)

    def get_general_settings(self):
        self.discovery_calls += 1
        if self.discovery_error is not None:
            raise self.discovery_error
        return SimpleNamespace(get_raw=lambda: {"studioExternalUrl": self.external, "secret": "settings-secret"})


def worker(url="https://worker.example", name="Worker-A", policy="new", **extra):
    return {"worker_url": url, "worker_name": name, "worker_naming_convention": policy, **extra}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"nodeId": "node", "nodeID": "alias", "installId": "install"}, "node"),
        ({"nodeId": "", "nodeID": "alias", "installId": "install"}, "alias"),
        ({"nodeId": 0, "nodeID": None, "installId": "install", "installID": "alias"}, "install"),
        ({"nodeId": False, "installId": "", "installID": "alias"}, "alias"),
        ({"nodeId": None, "installId": "", "installID": 0}, 0),
        ({}, None),
    ],
)
def test_legacy_precedence_and_falsey_values(raw, expected):
    client = FakeClient(raw=raw, discovery_error=AssertionError("unexpected discovery"))
    assert get_instance_name(client) == expected
    result = resolve_instance_identity(client)
    assert (result.identity, result.method, result.fallback_reason) == (expected, "legacy", None)
    assert client.discovery_calls == 0


@pytest.mark.parametrize("workers", [None, [], [worker(policy=None)], [worker(policy="")], [worker(policy="  ")], [{}]])
def test_legacy_does_not_discover_or_validate_names_urls(workers):
    client = FakeClient(raw={"nodeId": "design"}, discovery_error=AssertionError("unexpected discovery"))
    assert resolve_instance_identity(client, workers).identity == "design"
    assert client.discovery_calls == 0


@pytest.mark.parametrize("bad", ["New", "legacy ", "bogus", False, 1, [], {}])
def test_invalid_enabled_policy_rejected_even_with_no_new(bad):
    with pytest.raises(ValueError, match="naming convention"):
        resolve_instance_identity(FakeClient(), [worker(policy=bad)])


@pytest.mark.parametrize("bad", ["", {}, (), 1, [None], ["worker"], [[]]])
def test_malformed_worker_list_rejected(bad):
    with pytest.raises(ValueError, match="worker_hosts"):
        resolve_instance_identity(FakeClient(), bad)


@pytest.mark.parametrize("disabled", [False, 0, "false", " FALSE ", "0", "no", "n", "off", ""])
def test_disabled_worker_excluded_from_policy_matching_and_collision(disabled):
    workers = [worker(), worker(name="Worker-A", policy="invalid", worker_enabled=disabled)]
    client = FakeClient()
    result = resolve_instance_identity(client, workers)
    assert result.identity == "Worker-A"
    assert result.method == "worker-name-external-match"
    assert client.legacy_calls == 0


@pytest.mark.parametrize("enabled", [None, True, 1, 0.5, "true", "yes", "y", "on", "unexpected"])
def test_enabled_semantics_match_initialization(enabled):
    client = FakeClient()
    result = resolve_instance_identity(client, [worker(worker_enabled=enabled)])
    assert result.identity == "Worker-A"


def test_local_legacy_match_wins_over_different_new_worker():
    client = FakeClient(raw={"nodeId": "design"})
    workers = [worker(policy="legacy", name="ignored"), worker(url="https://other", name="other")]
    result = resolve_instance_identity(client, workers)
    assert (result.identity, result.method, result.fallback_reason) == ("design", "matched-legacy", None)


def test_new_name_is_trimmed_case_sensitive_and_label_ignored():
    client = FakeClient(legacy_error=AssertionError("legacy must not be read"))
    workers = [worker(name="  Worker-A  ", worker_label="different"), worker(url="https://other", name="worker-a", policy="legacy")]
    original = copy.deepcopy(workers)
    result = resolve_instance_identity(client, workers)
    assert result.identity == "Worker-A"
    assert result.method == "worker-name-external-match"
    assert result.fallback_reason is None
    assert workers == original


@pytest.mark.parametrize("name", [None, "", "  ", ".", "..", "unsafe/path", "unsafe\\path", "space name", "é", 42, False])
def test_invalid_selected_new_names_rejected(name):
    with pytest.raises(ValueError, match="Name"):
        resolve_instance_identity(FakeClient(), [worker(name=name, worker_label="safe")])


@pytest.mark.parametrize("policy", ["legacy", "new"])
def test_duplicate_name_on_other_enabled_worker_is_error(policy):
    workers = [worker(), worker(url="https://other", name=" Worker-A ", policy=policy)]
    with pytest.raises(ValueError, match="duplicated"):
        resolve_instance_identity(FakeClient(), workers)


@pytest.mark.parametrize(
    ("external", "configured"),
    [
        (" HTTPS://WORKER.Example:443/ ", "https://worker.example"),
        ("http://WORKER.example:80", "HTTP://worker.example/"),
        ("https://[::1]:443/", "HTTPS://[::1]"),
        ("https://192.0.2.1:8443/path/", "https://192.0.2.1:8443/path/"),
    ],
)
def test_url_normalization_matches_only_approved_equivalences(external, configured):
    assert resolve_instance_identity(FakeClient(external=external), [worker(url=configured)]).identity == "Worker-A"


@pytest.mark.parametrize(
    ("external", "configured"),
    [
        ("http://worker.example", "https://worker.example"),
        ("https://worker.example:444", "https://worker.example"),
        ("https://worker.example/path", "https://worker.example/path/"),
        ("https://worker.example/Path", "https://worker.example/path"),
        ("https://worker.example/%41", "https://worker.example/A"),
        ("https://192.0.2.1", "https://worker.example"),
        ("https://worker.example/a/../b", "https://worker.example/b"),
    ],
)
def test_distinct_urls_fall_back(external, configured):
    result = resolve_instance_identity(FakeClient(raw={"nodeId": "design"}, external=external), [worker(url=configured)])
    assert (result.identity, result.method, result.fallback_reason) == (
        "design", "legacy-fallback", "no enabled worker matches external URL"
    )


@pytest.mark.parametrize(
    "bad_url",
    [None, "", "worker.example", "192.0.2.1", "worker.example:443", "ftp://worker.example", "https://", "https://worker.example:abc", "https://worker.example:99999", "https://worker.example:", "https://user:secret@worker.example", "https://worker.example?secret=value", "https://worker.example#secret", "https://worker.example?", "https://worker.example#", "https://[::1", "https://worker.example/a b", "https://worker.example\\path"],
)
def test_unmatchable_discovered_and_configured_urls_fall_back_without_secrets(bad_url, caplog):
    client = FakeClient(raw={"nodeId": "design"}, external=bad_url)
    result = resolve_instance_identity(client, [worker(url=bad_url)])
    assert result.method == "legacy-fallback"
    assert result.fallback_reason == "external URL missing or unmatchable"
    assert result.identity == "design"
    assert "secret" not in caplog.text


def test_malformed_sibling_does_not_hide_duplicate_valid_matches(caplog):
    workers = [worker(url="https://user:secret@host"), worker(), worker(name="other")]
    with pytest.raises(ValueError, match="Multiple enabled"):
        resolve_instance_identity(FakeClient(), workers)
    assert "secret" not in caplog.text
    assert "unmatchable" in caplog.text


@pytest.mark.parametrize("error", [DataikuException("request-secret"), ConnectionError("request-secret"), Timeout("request-secret")])
def test_discovery_failures_fall_back_without_exception_details(error, caplog):
    result = resolve_instance_identity(FakeClient(raw={"installID": "design"}, discovery_error=error), [worker()])
    assert (result.identity, result.method, result.fallback_reason) == ("design", "legacy-fallback", "general settings discovery failed")
    assert "request-secret" not in caplog.text
    assert "settings-secret" not in caplog.text


def test_legacy_errors_and_unexpected_discovery_errors_propagate():
    failure = RuntimeError("failure")
    with pytest.raises(RuntimeError, match="failure"):
        resolve_instance_identity(FakeClient(legacy_error=failure))
    with pytest.raises(RuntimeError, match="failure"):
        resolve_instance_identity(FakeClient(discovery_error=DataikuException("denied"), legacy_error=failure), [worker()])
    with pytest.raises(RuntimeError, match="failure"):
        resolve_instance_identity(FakeClient(discovery_error=failure), [worker()])


def test_import_has_no_remote_requests(monkeypatch):
    import dataikuapi.dssclient
    import data_collection.data_collection.instance as instance

    def unexpected(*args, **kwargs):
        raise AssertionError("unexpected network request")

    monkeypatch.setattr(dataikuapi.dssclient.DSSClient, "_perform_http", unexpected, raising=False)
    importlib.reload(instance)
    assert instance.resolve_instance_identity(FakeClient(raw={"nodeId": "design"})).identity == "design"
