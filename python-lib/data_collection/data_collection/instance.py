from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

from requests.exceptions import RequestException

from dataikuapi.dssclient import DSSClient
from dataikuapi.utils import DataikuException

logger = logging.getLogger(__name__)


def get_instance_info_raw(client: DSSClient) -> Dict[str, Any]:
    """Return raw instance info JSON from DSS."""

    return client.get_instance_info().raw


def get_instance_name(client: DSSClient) -> Optional[str]:
    """Return stable instance name for partitioning.

    Prefers nodeId/nodeID, falls back to installId/installID.
    """

    raw = get_instance_info_raw(client)

    node_id = raw.get("nodeId") or raw.get("nodeID")
    install_id = raw.get("installId") or raw.get("installID")

    return node_id or install_id


@dataclass(frozen=True)
class InstanceIdentity:
    identity: str | None
    method: str
    fallback_reason: str | None = None


def _worker_enabled(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    normalized = str(value).strip().lower()
    if normalized in {"true", "1", "yes", "y", "on"}:
        return True
    if normalized in {"false", "0", "no", "n", "off", ""}:
        return False
    return True


def _normalized_worker_url(value: Any) -> tuple[str, str, int | None, str] | None:
    if not isinstance(value, str):
        return None
    url = value.strip()
    if not url or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in url):
        return None
    if "?" in url or "#" in url or "\\" in url:
        return None
    try:
        parsed = urlsplit(url)
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        return None
    if (
        parsed.scheme not in {"http", "https"}
        or not hostname
        or not parsed.netloc
        or "@" in parsed.netloc
        or parsed.netloc.endswith(":")
    ):
        return None
    if (parsed.scheme, port) in {("http", 80), ("https", 443)}:
        port = None
    path = "" if parsed.path == "/" else parsed.path
    return parsed.scheme, hostname, port, path


def resolve_instance_identity(
    client: DSSClient, worker_hosts: list[Mapping[str, Any]] | None = None
) -> InstanceIdentity:
    """Resolve a local identity using explicitly supplied effective workers."""
    if worker_hosts is None:
        worker_hosts = []
    if not isinstance(worker_hosts, list):
        raise ValueError("worker_hosts must be a list of worker objects")

    enabled_workers: list[tuple[Mapping[str, Any], str]] = []
    for worker in worker_hosts:
        if not isinstance(worker, Mapping):
            raise ValueError("worker_hosts must contain only worker objects")
        if not _worker_enabled(worker.get("worker_enabled")):
            continue
        policy = worker.get("worker_naming_convention")
        if policy is None or (isinstance(policy, str) and not policy.strip()):
            policy = "legacy"
        if not isinstance(policy, str) or policy not in {"legacy", "new"}:
            raise ValueError("Invalid worker naming convention for an enabled worker")
        enabled_workers.append((worker, policy))

    if not any(policy == "new" for _, policy in enabled_workers):
        return InstanceIdentity(get_instance_name(client), "legacy")

    try:
        external_url = client.get_general_settings().get_raw().get("studioExternalUrl")
    except (DataikuException, RequestException):
        reason = "general settings discovery failed"
        logger.warning("Worker identity discovery failed; using legacy identity")
        return InstanceIdentity(get_instance_name(client), "legacy-fallback", reason)

    normalized_external = _normalized_worker_url(external_url)
    if normalized_external is None:
        reason = "external URL missing or unmatchable"
        logger.warning("Worker identity external URL unavailable; using legacy identity")
        return InstanceIdentity(get_instance_name(client), "legacy-fallback", reason)

    matches = []
    for worker, policy in enabled_workers:
        normalized_url = _normalized_worker_url(worker.get("worker_url"))
        if normalized_url is None:
            logger.warning("An enabled worker URL is unmatchable and was excluded")
        elif normalized_url == normalized_external:
            matches.append((worker, policy))

    if len(matches) > 1:
        raise ValueError("Multiple enabled workers match the local external URL")
    if not matches:
        reason = "no enabled worker matches external URL"
        logger.warning("No worker matches the local external URL; using legacy identity")
        return InstanceIdentity(get_instance_name(client), "legacy-fallback", reason)

    selected, policy = matches[0]
    if policy == "legacy":
        return InstanceIdentity(get_instance_name(client), "matched-legacy")

    name = selected.get("worker_name")
    if not isinstance(name, str):
        raise ValueError("Matched New worker Name must be a safe nonblank string")
    name = name.strip()
    if name in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
        raise ValueError("Matched New worker Name must be a safe nonblank string")
    if any(
        worker is not selected
        and isinstance(worker.get("worker_name"), str)
        and worker["worker_name"].strip() == name
        for worker, _ in enabled_workers
    ):
        raise ValueError("Matched New worker Name is duplicated by an enabled worker")
    return InstanceIdentity(name, "worker-name-external-match")
