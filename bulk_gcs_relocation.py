#!/usr/bin/env python3
"""Relocate GCS buckets from one location to another.

This script lists buckets in the specified GCP project, optionally filtered by
``--list-prefix``. Buckets whose location matches ``--source-location`` are
relocated to ``--target-location``. Buckets already in the target location, and
buckets in any other location, are skipped.

Some relocation paths require a final synchronization step that write-locks the
bucket. With ``--apply``, each worker submits that step once
``finalizationState`` is ``READY`` and either progress is at least 99% or the
progress counters explicitly report no bytes, objects, or sync work remaining.
Empty buckets often stay at 0% after they are ready, so the remaining-work
check keeps those workers from polling until the progress field moves. The
write lock TTL is 12 hours, sent as the protobuf duration ``43200s``. Dry-run
is the default and only runs ``validateOnly``. Relocations that do not need a
write lock report ``finalizationState`` ``NOT_REQUIRED``.

Each relocation is timed from the relocate request until the operation is done.
The elapsed time is printed to stdout when the operation completes. A line is
also printed when the write lock is submitted.

On interrupt (for example Ctrl+C), queued buckets are not started. In-progress
relocation operations are allowed to finish, and a message is printed while
the script waits.

Prerequisites
-------------
- Python 3.9+
- ``pip install -r requirements.txt``
- Application Default Credentials::

      gcloud auth application-default login

- Storage Intelligence is already configured for the project
- Bucket tags are already removed when the relocation path requires it

``--apply`` sets the bucket soft-delete retention to 7 days when it is missing
or shorter, then starts the relocation. A retention that is already at least 7
days is left unchanged. Dry-run reports that update and does not change the
bucket. This script does not change Storage Intelligence or bucket tags.

- IAM permissions: ``storage.buckets.list``, ``storage.buckets.get``,
  ``storage.buckets.update``, ``storage.buckets.relocate``,
  ``storage.bucketOperations.get``, ``storage.objects.list``,
  ``storage.objects.get`` (Storage Admin covers these)

Usage
-----
Preview relocation (default dry-run) of the first 10 buckets in the source
location::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --limit 10 --verbose

Relocate every bucket in the source location::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply

Apply with explicit worker count, poll interval, and JSON audit log::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --workers 8 --poll-interval 60 --output-json results.jsonl

Relocate specific buckets::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --buckets my-bucket-a,my-bucket-b

Skip bucket names listed in a file (one name per line)::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --exclude-file buckets-to-skip.txt

Relocate only the bucket names listed in a file::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --apply --include-file buckets-to-move.txt

List only buckets whose names start with a prefix::

    python bulk_gcs_relocation.py --project MY_PROJECT --source-location US --target-location us-central1 --list-prefix logs-
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from concurrent.futures import CancelledError, ProcessPoolExecutor, as_completed
from typing import Any
from urllib.parse import quote

import requests
from google.auth.transport.requests import AuthorizedSession
from google.cloud import storage

MAX_RETRIES = 3
RETRY_BASE_DELAY_SECONDS = 2
HTTP_TIMEOUT_SECONDS = 120
RETRYABLE_STATUS_CODES = frozenset({429, 500, 503, 504})

LIST_PREFIX = ""
# google.protobuf.Duration: a trailing "s" is required. 43200s is 12 hours.
FINALIZE_TTL = "43200s"
FINALIZE_PROGRESS_PERCENT = 99
# Write-downtime relocation requires soft delete retention of at least 7 days.
SOFT_DELETE_MIN_SECONDS = 7 * 24 * 60 * 60
DEFAULT_POLL_INTERVAL_SECONDS = 60

JSON_API_ROOT = "https://storage.googleapis.com/storage/v1"

# Bucket relocation is not wrapped by google-cloud-storage.
RELOCATE_METHOD = "POST"


class StorageApiError(Exception):
    """HTTP error from the Cloud Storage JSON API."""

    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        if status_code:
            super().__init__(f"HTTP {status_code}: {message}")
        else:
            super().__init__(message)


def locations_match(location: str | None, expected: str) -> bool:
    """Return True if *location* matches *expected*, ignoring case."""
    return (location or "").strip().lower() == expected.strip().lower()


def format_elapsed(seconds: float) -> str:
    """Return a clock duration plus the raw seconds, e.g. ``1h 23m 04s (4984.1s)``."""
    whole = int(seconds)
    hours, remainder = divmod(whole, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        clock = f"{hours}h {minutes:02d}m {secs:02d}s"
    elif minutes:
        clock = f"{minutes}m {secs:02d}s"
    else:
        clock = f"{seconds:.1f}s"
    return f"{clock} ({seconds:.1f}s)"


def operation_id_from_name(name: str) -> str:
    """Return the operation id from a Storage long-running operation name."""
    marker = "/operations/"
    index = name.rfind(marker)
    operation_id = name[index + len(marker) :] if index != -1 else name.rsplit("/", 1)[-1]
    operation_id = operation_id.strip()
    if not operation_id:
        raise ValueError(f"Cannot parse operation id from {name!r}")
    return operation_id


def operation_metadata(operation: dict[str, Any]) -> dict[str, Any]:
    metadata = operation.get("metadata") or {}
    if not isinstance(metadata, dict):
        return {}
    return metadata


def progress_percent(operation: dict[str, Any]) -> int | None:
    """Return commonMetadata.progressPercent, or None when it is absent."""
    common = operation_metadata(operation).get("commonMetadata") or {}
    if not isinstance(common, dict):
        return None
    value = common.get("progressPercent")
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _counter(progress: dict[str, Any], key: str) -> int | None:
    """Return a progress counter as an int, or None when it is missing."""
    value = progress.get(key)
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def copy_has_no_remaining_work(operation: dict[str, Any]) -> bool:
    """Return True when every remaining-work counter is explicitly zero.

    A value of -1 for progressPercent means the estimate is unknown. These
    counters are the signal that an empty or already-copied bucket is idle.
    Missing counters do not count as zero.
    """
    progress = operation_metadata(operation).get("progress") or {}
    if not isinstance(progress, dict):
        return False
    counts = (
        _counter(progress, "remainingBytes"),
        _counter(progress, "remainingObjectCount"),
        _counter(progress, "remainingSyncCount"),
    )
    return all(count == 0 for count in counts)


def ready_to_finalize(operation: dict[str, Any]) -> bool:
    """Return True when the write lock can be submitted."""
    if operation_metadata(operation).get("finalizationState") != "READY":
        return False
    progress = progress_percent(operation)
    if progress is not None and progress >= FINALIZE_PROGRESS_PERCENT:
        return True
    return copy_has_no_remaining_work(operation)


def _is_done(operation: dict[str, Any]) -> bool:
    done = operation.get("done")
    return done is True or done == "true"


def _error_messages(operation: dict[str, Any]) -> list[str]:
    messages: list[str] = []
    error = operation.get("error")
    if isinstance(error, dict):
        if error.get("message"):
            messages.append(str(error["message"]))
        details = error.get("errors") or []
        if isinstance(details, list):
            for detail in details:
                if isinstance(detail, dict) and detail.get("message"):
                    messages.append(str(detail["message"]))
                elif isinstance(detail, str):
                    messages.append(detail)
    elif isinstance(error, str):
        messages.append(error)

    for key in ("metadata", "response"):
        container = operation.get(key)
        if not isinstance(container, dict):
            continue
        nested = container.get("errors") or []
        if not isinstance(nested, list):
            continue
        for item in nested:
            if isinstance(item, dict) and item.get("message"):
                messages.append(str(item["message"]))
            elif isinstance(item, str):
                messages.append(item)
    return messages


def _join_unique(messages: list[str]) -> str | None:
    unique: list[str] = []
    for message in messages:
        if message and message not in unique:
            unique.append(message)
    if not unique:
        return None
    return "; ".join(unique)


def blocking_failure(operation: dict[str, Any]) -> str | None:
    """Return a failure message when the operation cannot continue, else None."""
    metadata = operation_metadata(operation)
    messages: list[str] = []
    relocation_state = metadata.get("relocationState")
    finalization_state = metadata.get("finalizationState")
    if relocation_state in {"FAILED", "CANCELLED"}:
        messages.append(f"relocationState={relocation_state}")
        messages.extend(_error_messages(operation))
    elif finalization_state == "BLOCKED_ON_ERRORS":
        messages.append("finalizationState=BLOCKED_ON_ERRORS")
        messages.extend(_error_messages(operation))
    elif _is_done(operation):
        messages.extend(_error_messages(operation))
    return _join_unique(messages)


def _format_progress(progress: int | None) -> str:
    if progress is None:
        return "unknown"
    return f"{progress}%"


def _retry_delay(attempt: int) -> float:
    return RETRY_BASE_DELAY_SECONDS * (2 ** (attempt - 1))


def _response_error_message(response: requests.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        text = (response.text or response.reason or "request failed").strip()
        return text[:500]

    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])[:500]
        if payload.get("message"):
            return str(payload["message"])[:500]
    text = (response.text or response.reason or "request failed").strip()
    return text[:500]


def _bucket_api_url(bucket_name: str) -> str:
    return f"{JSON_API_ROOT}/b/{quote(bucket_name, safe='')}"


def _request_once(
    session: AuthorizedSession,
    method: str,
    url: str,
    json_body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"timeout": HTTP_TIMEOUT_SECONDS}
    if json_body is not None:
        kwargs["json"] = json_body
    try:
        response = session.request(method, url, **kwargs)
    except (requests.ConnectionError, requests.Timeout):
        raise
    if response.status_code not in range(200, 300):
        raise StorageApiError(response.status_code, _response_error_message(response))
    if not response.content:
        raise StorageApiError(response.status_code, "Empty response body")
    try:
        payload = response.json()
    except ValueError as exc:
        raise StorageApiError(response.status_code, f"Invalid JSON response: {exc}") from exc
    if not isinstance(payload, dict):
        raise StorageApiError(response.status_code, "Expected a JSON object")
    return payload


def _request_with_retry(
    session: AuthorizedSession,
    method: str,
    url: str,
    json_body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Retry retryable HTTP statuses and connection errors.

    Callers retry the initiate POST only until an operation id is returned.
    After that, only status GETs use this helper.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            return _request_once(session, method, url, json_body)
        except StorageApiError as exc:
            if attempt < MAX_RETRIES and exc.status_code in RETRYABLE_STATUS_CODES:
                time.sleep(_retry_delay(attempt))
                continue
            raise
        except (requests.ConnectionError, requests.Timeout):
            if attempt < MAX_RETRIES:
                time.sleep(_retry_delay(attempt))
                continue
            raise
    raise StorageApiError(0, "Request failed without a response")


def soft_delete_retention_seconds(bucket: dict[str, Any]) -> int:
    """Return the bucket soft-delete retention in seconds, or 0 when disabled."""
    policy = bucket.get("softDeletePolicy") or {}
    if not isinstance(policy, dict):
        return 0
    value = policy.get("retentionDurationSeconds")
    if value is None:
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _get_bucket(session: AuthorizedSession, bucket_name: str) -> dict[str, Any]:
    return _request_with_retry(session, "GET", _bucket_api_url(bucket_name))


def _ensure_soft_delete(
    session: AuthorizedSession,
    bucket_name: str,
    dry_run: bool,
) -> None:
    """Raise soft-delete retention to 7 days before a new relocation starts.

    Dry-run only logs the change. An existing retention of at least 7 days is
    left as it is. Call this before ``_post_relocate``, not while adopting an
    operation that has already started.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        bucket = _get_bucket(session, bucket_name)
        current = soft_delete_retention_seconds(bucket)
        if current >= SOFT_DELETE_MIN_SECONDS:
            return
        if dry_run:
            _log(
                f"{bucket_name} soft delete retention is {current}s; "
                f"would set {SOFT_DELETE_MIN_SECONDS}s before relocate"
            )
            return
        _log(
            f"{bucket_name} setting soft delete retention from {current}s "
            f"to {SOFT_DELETE_MIN_SECONDS}s"
        )
        url = _bucket_api_url(bucket_name)
        metageneration = bucket.get("metageneration")
        if metageneration is not None:
            url = f"{url}?ifMetagenerationMatch={quote(str(metageneration), safe='')}"
        try:
            _request_with_retry(
                session,
                "PATCH",
                url,
                {
                    "softDeletePolicy": {
                        "retentionDurationSeconds": str(SOFT_DELETE_MIN_SECONDS),
                    }
                },
            )
        except StorageApiError as exc:
            if _is_empty_success(exc):
                return
            if exc.status_code == 412 and attempt < MAX_RETRIES:
                time.sleep(_retry_delay(attempt))
                continue
            raise
        return


def _start_relocate(
    session: AuthorizedSession,
    bucket_name: str,
    dry_run: bool,
    target_location: str,
) -> dict[str, Any]:
    """Set soft delete when needed, then start a relocation."""
    _ensure_soft_delete(session, bucket_name, dry_run)
    return _post_relocate(session, bucket_name, dry_run, target_location)


def _post_relocate(
    session: AuthorizedSession,
    bucket_name: str,
    dry_run: bool,
    target_location: str,
) -> dict[str, Any]:
    url = f"{_bucket_api_url(bucket_name)}/relocate"
    body = {
        "destinationLocation": target_location,
        "validateOnly": dry_run,
    }
    return _request_with_retry(session, RELOCATE_METHOD, url, body)


def _get_operation(
    session: AuthorizedSession,
    bucket_name: str,
    operation_id: str,
) -> dict[str, Any]:
    quoted_id = quote(operation_id, safe="")
    url = f"{_bucket_api_url(bucket_name)}/operations/{quoted_id}"
    return _request_with_retry(session, "GET", url)


def _is_validate_only(operation: dict[str, Any]) -> bool:
    value = operation_metadata(operation).get("validateOnly")
    return value is True or value == "true"


def _is_relocate_operation(operation: dict[str, Any]) -> bool:
    metadata = operation_metadata(operation)
    common = metadata.get("commonMetadata") or {}
    if isinstance(common, dict) and common.get("type") == "relocate-bucket":
        return True
    return "relocationState" in metadata


def _list_operations(
    session: AuthorizedSession,
    bucket_name: str,
) -> list[dict[str, Any]]:
    url = f"{_bucket_api_url(bucket_name)}/operations"
    payload = _request_with_retry(session, "GET", url)
    operations = payload.get("operations") or []
    if not isinstance(operations, list):
        return []
    return [operation for operation in operations if isinstance(operation, dict)]


def active_relocate_operation(
    operations: list[dict[str, Any]],
    dry_run: bool,
) -> dict[str, Any] | None:
    """Return an unfinished relocate operation for this run mode, if one exists."""
    for operation in operations:
        if _is_done(operation) or not _is_relocate_operation(operation):
            continue
        if operation_metadata(operation).get("relocationState") in {"FAILED", "CANCELLED"}:
            continue
        if _is_validate_only(operation) != dry_run:
            continue
        return operation
    return None


def unfinished_relocate_operation(
    operations: list[dict[str, Any]],
    dry_run: bool,
) -> dict[str, Any] | None:
    """Return the relocate operation that must be adopted before another can start.

    A failed or dry-run operation still blocks a new relocate until it is done.
    """
    live = active_relocate_operation(operations, dry_run)
    if live is not None:
        return live
    for operation in operations:
        if _is_done(operation) or not _is_relocate_operation(operation):
            continue
        return operation
    return None


def _advance_relocation(
    session: AuthorizedSession,
    bucket_name: str,
    operation_id: str,
) -> dict[str, Any]:
    """Submit finalization once. Status polling retries GETs, not this POST."""
    quoted_id = quote(operation_id, safe="")
    url = (
        f"{_bucket_api_url(bucket_name)}/operations/{quoted_id}/advanceRelocateBucket"
    )
    return _request_once(session, "POST", url, {"ttl": FINALIZE_TTL})


def _is_not_ready_to_finalize(exc: StorageApiError) -> bool:
    return exc.status_code == 400 and "not ready" in str(exc).lower()


def _is_concurrency_limit(message: str) -> bool:
    return "too many concurrent bucket relocations" in message.lower()


def _is_existing_operation_conflict(exc: StorageApiError) -> bool:
    """True when a new relocate is refused because a long-running operation exists."""
    text = str(exc).lower()
    return exc.status_code == 412 and "existing" in text and "operation" in text


def _is_empty_success(exc: StorageApiError) -> bool:
    """True when a 2xx response has no body.

    ``advanceRelocateBucket`` can accept the write lock and return an empty
    body. Status GETs can also come back empty. Neither response is a failure.
    """
    return 200 <= exc.status_code < 300 and "Empty response body" in str(exc)


def _log(message: str) -> None:
    print(message, flush=True)


def _log_finalizing(
    bucket_name: str,
    source_location: str,
    target_location: str,
) -> None:
    _log(
        f"finalizing {bucket_name} {source_location} -> {target_location} "
        f"(write lock submitted, ttl={FINALIZE_TTL})"
    )


def load_bucket_file(path: str) -> set[str]:
    """Return bucket names from a one-name-per-line file.

    Blank lines and a ``bucket_name`` header are ignored.
    """
    try:
        lines = open(path, encoding="utf-8").read().splitlines()
    except OSError as exc:
        raise ValueError(f"Cannot read bucket file {path}: {exc}") from exc
    names: set[str] = set()
    for line in lines:
        name = line.strip()
        if not name or name.lower() == "bucket_name":
            continue
        names.add(name)
    if not names:
        raise ValueError(f"Bucket file {path} does not contain any bucket names")
    return names


def parse_bucket_list(value: str) -> list[str]:
    """Return unique bucket names from a comma-separated list, in order."""
    names: list[str] = []
    seen: set[str] = set()
    for part in value.split(","):
        name = part.strip()
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return names


def _bucket_in_project(
    client: storage.Client,
    project: str,
    bucket_name: str,
) -> storage.Bucket | None:
    """Return the bucket when it belongs to *project*."""
    for bucket in client.list_buckets(project=project, prefix=bucket_name):
        if bucket.name == bucket_name:
            return bucket
    return None


def _exclude_result(bucket_name: str) -> dict[str, Any]:
    return {
        "bucket": bucket_name,
        "status": "skipped",
        "reason": "excluded",
    }


def _classify_bucket(
    bucket: storage.Bucket,
    relocate_names: list[str],
    skipped: list[dict[str, Any]],
    limit: int | None,
    source_location: str,
    target_location: str,
    exclude_names: set[str] | None = None,
) -> None:
    """Append a bucket to the relocate list or the skipped-results list."""
    if exclude_names and bucket.name in exclude_names:
        skipped.append(_exclude_result(bucket.name))
        return
    location = bucket.location
    location_type = bucket.location_type
    if locations_match(location, source_location):
        if limit is not None and len(relocate_names) >= limit:
            skipped.append(
                {
                    "bucket": bucket.name,
                    "status": "skipped",
                    "reason": "over_limit",
                    "location": location,
                    "location_type": location_type,
                }
            )
            return
        relocate_names.append(bucket.name)
        return

    if locations_match(location, target_location):
        reason = "already_in_destination"
    else:
        reason = "not_in_source_location"
    skipped.append(
        {
            "bucket": bucket.name,
            "status": "skipped",
            "reason": reason,
            "location": location,
            "location_type": location_type,
        }
    )


def list_relocation_candidates(
    client: storage.Client,
    project: str,
    source_location: str,
    target_location: str,
    list_prefix: str = LIST_PREFIX,
    limit: int | None = None,
    bucket_names: list[str] | None = None,
    exclude_names: set[str] | None = None,
    include_names: set[str] | None = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Return source-location bucket names and skipped non-matching buckets.

    *limit* applies after the source-location filter, the include file, and
    the exclude file. When *bucket_names* is omitted, listing stops once that
    many relocation candidates have been collected. An explicit name, or an
    include-file name, that is not in the project is returned as a failed
    result.
    """
    relocate_names: list[str] = []
    skipped: list[dict[str, Any]] = []
    excluded = exclude_names or set()
    if bucket_names is not None:
        for name in bucket_names:
            if include_names is not None and name not in include_names:
                skipped.append(
                    {
                        "bucket": name,
                        "status": "skipped",
                        "reason": "not_in_include",
                    }
                )
                continue
            if name in excluded:
                skipped.append(_exclude_result(name))
                continue
            bucket = _bucket_in_project(client, project, name)
            if bucket is None:
                skipped.append(
                    {
                        "bucket": name,
                        "status": "failed",
                        "reason": "not_found",
                        "error": f"Bucket {name} was not found in project {project}",
                    }
                )
                continue
            _classify_bucket(
                bucket,
                relocate_names,
                skipped,
                limit,
                source_location,
                target_location,
                excluded,
            )
        return relocate_names, skipped

    seen_include: set[str] = set()
    listing_complete = True
    for bucket in client.list_buckets(project=project, prefix=list_prefix):
        if include_names is not None and bucket.name not in include_names:
            continue
        if include_names is not None:
            seen_include.add(bucket.name)
        _classify_bucket(
            bucket,
            relocate_names,
            skipped,
            limit,
            source_location,
            target_location,
            excluded,
        )
        if limit is not None and len(relocate_names) >= limit:
            listing_complete = False
            break
    if include_names is not None and listing_complete:
        for name in sorted(include_names - seen_include):
            if name in excluded:
                skipped.append(_exclude_result(name))
                continue
            skipped.append(
                {
                    "bucket": name,
                    "status": "failed",
                    "reason": "not_found",
                    "error": f"Bucket {name} was not found in project {project}",
                }
            )
    return relocate_names, skipped


def _failure_result(
    bucket_name: str,
    message: str,
    elapsed_seconds: float,
    source_location: str,
    target_location: str,
    operation_name: str | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "bucket": bucket_name,
        "status": "failed",
        "error": message,
        "elapsed_seconds": elapsed_seconds,
        "source_location": source_location,
        "destination_location": target_location,
    }
    if operation_name:
        result["operation"] = operation_name
    return result


def process_bucket(
    bucket_name: str,
    project: str,
    dry_run: bool,
    poll_interval: float,
    verbose: bool,
    source_location: str,
    target_location: str,
) -> dict[str, Any]:
    """Relocate one bucket and log the elapsed time when the operation finishes."""
    started = time.perf_counter()
    operation_name = ""

    def fail(message: str) -> dict[str, Any]:
        elapsed = round(time.perf_counter() - started, 1)
        suffix = f" operation={operation_name}" if operation_name else ""
        _log(f"failed {bucket_name} after {format_elapsed(elapsed)}: {message}{suffix}")
        return _failure_result(
            bucket_name,
            message,
            elapsed,
            source_location,
            target_location,
            operation_name or None,
        )

    try:
        client = storage.Client(project=project)
        session = AuthorizedSession(client._credentials)
        operation = unfinished_relocate_operation(
            _list_operations(session, bucket_name),
            dry_run,
        )
        if operation is None:
            operation = _start_relocate(
                session, bucket_name, dry_run, target_location
            )
        else:
            _log(f"adopting {bucket_name} operation={operation.get('name')}")
    except StorageApiError as exc:
        if not _is_existing_operation_conflict(exc):
            return fail(str(exc))
        operation = unfinished_relocate_operation(
            _list_operations(session, bucket_name),
            dry_run,
        )
        if operation is None:
            return fail(str(exc))
        _log(f"adopting {bucket_name} operation={operation.get('name')}")
    except Exception as exc:
        return fail(str(exc))

    operation_name = str(operation.get("name") or "")
    try:
        operation_id = operation_id_from_name(operation_name)
    except ValueError as exc:
        return fail(str(exc))

    advance_submitted = False
    advance_maybe_accepted = False
    while True:
        failure = blocking_failure(operation)
        if failure:
            if not _is_concurrency_limit(failure):
                return fail(failure)
            _log(f"{bucket_name} waiting {poll_interval:.0f}s to retry: {failure}")
            time.sleep(poll_interval)
            # The failed attempt remains the bucket's long-running operation until
            # it is done. Starting another relocate returns HTTP 412 until then.
            if not _is_done(operation):
                try:
                    operation = _get_operation(session, bucket_name, operation_id)
                except StorageApiError as exc:
                    if _is_empty_success(exc):
                        continue
                    return fail(str(exc))
                except Exception as exc:
                    return fail(str(exc))
                continue
            try:
                operation = _start_relocate(
                    session, bucket_name, dry_run, target_location
                )
            except StorageApiError as exc:
                if _is_concurrency_limit(str(exc)):
                    continue
                if not _is_existing_operation_conflict(exc):
                    return fail(str(exc))
                adopted = unfinished_relocate_operation(
                    _list_operations(session, bucket_name),
                    dry_run,
                )
                if adopted is None:
                    continue
                operation = adopted
                _log(f"adopting {bucket_name} operation={operation.get('name')}")
            except Exception as exc:
                return fail(str(exc))
            operation_name = str(operation.get("name") or "")
            try:
                operation_id = operation_id_from_name(operation_name)
            except ValueError as exc:
                return fail(str(exc))
            advance_submitted = False
            advance_maybe_accepted = False
            continue

        if _is_done(operation):
            metadata = operation_metadata(operation)
            finalization_state = metadata.get("finalizationState")
            finalized = advance_submitted or finalization_state in {
                "NOT_REQUIRED",
                "FINALIZED",
            }
            if not dry_run and not finalized:
                return fail("Relocation finished before finalization was submitted")
            elapsed = round(time.perf_counter() - started, 1)
            status = "would_relocate" if dry_run else "relocated"
            verb = "would_relocate" if dry_run else "completed"
            _log(
                f"{verb} {bucket_name} {source_location} -> "
                f"{target_location} in {format_elapsed(elapsed)}"
            )
            return {
                "bucket": bucket_name,
                "status": status,
                "source_location": source_location,
                "destination_location": target_location,
                "elapsed_seconds": elapsed,
                "operation": operation_name,
                "dry_run": dry_run,
            }

        if not dry_run and not advance_submitted:
            metadata = operation_metadata(operation)
            finalization_state = metadata.get("finalizationState")
            if finalization_state in {"NOT_REQUIRED", "RUNNING", "FINALIZED"}:
                # A dropped response can still have been accepted. Log the write
                # lock only when a later poll shows finalization actually started.
                if advance_maybe_accepted and finalization_state in {"RUNNING", "FINALIZED"}:
                    _log_finalizing(bucket_name, source_location, target_location)
                advance_submitted = True
                continue
            if ready_to_finalize(operation):
                try:
                    operation = _advance_relocation(session, bucket_name, operation_id)
                except StorageApiError as exc:
                    if _is_empty_success(exc):
                        advance_submitted = True
                        _log_finalizing(bucket_name, source_location, target_location)
                        continue
                    if exc.status_code in RETRYABLE_STATUS_CODES:
                        advance_maybe_accepted = True
                    elif not _is_not_ready_to_finalize(exc):
                        return fail(str(exc))
                except (requests.ConnectionError, requests.Timeout):
                    # The copy is still running. Refresh status on the next poll
                    # instead of starting another relocate request.
                    advance_maybe_accepted = True
                else:
                    advance_submitted = True
                    advance_maybe_accepted = False
                    _log_finalizing(bucket_name, source_location, target_location)
                    continue

        progress = _format_progress(progress_percent(operation))
        if verbose:
            metadata = operation_metadata(operation)
            _log(
                f"  poll {bucket_name}: "
                f"relocationState={metadata.get('relocationState', 'unknown')} "
                f"finalizationState={metadata.get('finalizationState', 'unknown')} "
                f"progress={progress}"
            )
        else:
            _log(f"{bucket_name} {progress}")

        time.sleep(poll_interval)
        try:
            operation = _get_operation(session, bucket_name, operation_id)
        except StorageApiError as exc:
            if _is_empty_success(exc):
                continue
            return fail(str(exc))
        except Exception as exc:
            return fail(str(exc))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Relocate GCS buckets from --source-location to --target-location "
            "in the specified GCP project."
        ),
    )
    parser.add_argument(
        "--project",
        required=True,
        help="GCP project ID",
    )
    parser.add_argument(
        "--source-location",
        required=True,
        help=(
            "Location to relocate buckets from, as Cloud Storage reports it "
            "(for example US, EU, or us-central1)"
        ),
    )
    parser.add_argument(
        "--target-location",
        required=True,
        help=(
            "Location to relocate buckets to, as Cloud Storage reports it "
            "(for example us-central1, US, or NAM4)"
        ),
    )
    parser.add_argument(
        "--list-prefix",
        default=LIST_PREFIX,
        help=(
            "Prefix used when listing buckets from the GCS API "
            f"(default: {LIST_PREFIX!r}, which lists every bucket in the project)"
        ),
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=os.cpu_count() or 4,
        help=(
            "Number of parallel worker processes (default: CPU core count). "
            "GCP limits how many concurrent bucket relocation operations can "
            "run (currently 30 concurrent relocations from the same source "
            "location in a project)"
        ),
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=DEFAULT_POLL_INTERVAL_SECONDS,
        help=(
            "Seconds between relocation operation status checks "
            f"(default: {DEFAULT_POLL_INTERVAL_SECONDS})"
        ),
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Validate relocation without moving data (default)",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help=(
            "Relocate buckets to --target-location. Submits the write-lock "
            "finalization step once the copy is ready, when that step is required."
        ),
    )
    parser.add_argument(
        "--buckets",
        default=None,
        help=(
            "Comma-separated bucket names to relocate. When omitted, every "
            "bucket in --source-location in the project is considered."
        ),
    )
    parser.add_argument(
        "--exclude-file",
        metavar="PATH",
        default=None,
        help=(
            "File of bucket names to exclude, one per line. A bucket_name "
            "header and blank lines are ignored."
        ),
    )
    parser.add_argument(
        "--include-file",
        metavar="PATH",
        default=None,
        help=(
            "File of bucket names to relocate, one per line. Only these "
            "buckets are considered. A bucket_name header and blank lines "
            "are ignored."
        ),
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Relocate at most N buckets in --source-location (useful for testing)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print skipped buckets and relocation state in addition to progress",
    )
    parser.add_argument(
        "--output-json",
        metavar="PATH",
        default=None,
        help="Write per-bucket results as JSON lines to PATH",
    )
    args = parser.parse_args(argv)
    args.project = args.project.strip()
    if not args.project:
        parser.error("--project is required")
    args.source_location = args.source_location.strip()
    args.target_location = args.target_location.strip()
    if not args.source_location:
        parser.error("--source-location is required")
    if not args.target_location:
        parser.error("--target-location is required")
    if args.source_location.lower() == args.target_location.lower():
        parser.error("--source-location and --target-location must be different")
    if args.workers < 1:
        parser.error("--workers must be >= 1")
    if args.poll_interval <= 0:
        parser.error("--poll-interval must be > 0")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be >= 1")
    if args.buckets is None:
        args.bucket_names = None
    else:
        args.bucket_names = parse_bucket_list(args.buckets)
        if not args.bucket_names:
            parser.error("--buckets requires at least one bucket name")
    if args.exclude_file is None:
        args.exclude_names = None
    else:
        try:
            args.exclude_names = load_bucket_file(args.exclude_file)
        except ValueError as exc:
            parser.error(str(exc))
    if args.include_file is None:
        args.include_names = None
    else:
        try:
            args.include_names = load_bucket_file(args.include_file)
        except ValueError as exc:
            parser.error(str(exc))
    return args


def _ignore_worker_signals() -> None:
    """Ignore Ctrl+C so the parent can wait for in-progress relocations."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)


def _print_summary(
    results: list[dict[str, Any]],
    dry_run: bool,
    source_location: str,
    target_location: str,
) -> int:
    counts: dict[str, int] = {}
    skip_reasons: dict[str, int] = {}
    for result in results:
        status = result["status"]
        counts[status] = counts.get(status, 0) + 1
        if status == "skipped":
            reason = result.get("reason", "skipped")
            skip_reasons[reason] = skip_reasons.get(reason, 0) + 1

    print(f"\nProcessed: {len(results)} buckets")
    if dry_run:
        print(f"  Would relocate: {counts.get('would_relocate', 0)}")
    else:
        print(f"  Relocated:      {counts.get('relocated', 0)}")
    print(f"  Skipped:        {counts.get('skipped', 0)}")
    if skip_reasons.get("already_in_destination"):
        print(
            f"    already in {target_location}: "
            f"{skip_reasons['already_in_destination']}"
        )
    if skip_reasons.get("not_in_source_location"):
        print(
            f"    not in {source_location}: "
            f"{skip_reasons['not_in_source_location']}"
        )
    if skip_reasons.get("over_limit"):
        print(f"    over --limit: {skip_reasons['over_limit']}")
    if skip_reasons.get("excluded"):
        print(f"    excluded by file: {skip_reasons['excluded']}")
    if skip_reasons.get("not_in_include"):
        print(f"    not in --include-file: {skip_reasons['not_in_include']}")
    if skip_reasons.get("interrupted"):
        print(f"    not started after interrupt: {skip_reasons['interrupted']}")
    print(f"  Failed:         {counts.get('failed', 0)}")

    would_relocate = counts.get("would_relocate", 0)
    if dry_run and would_relocate > 0:
        print("\nDry-run: no buckets relocated. Re-run with --apply to commit.")

    return 1 if counts.get("failed", 0) else 0


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    dry_run = not args.apply

    client = storage.Client(project=args.project)
    if args.exclude_names:
        print(
            f"Excluding {len(args.exclude_names)} bucket(s) listed in "
            f"{args.exclude_file}"
        )
    if args.include_names:
        print(
            f"Including {len(args.include_names)} bucket(s) listed in "
            f"{args.include_file}"
        )
    relocate_names, skipped = list_relocation_candidates(
        client,
        args.project,
        args.source_location,
        args.target_location,
        args.list_prefix,
        args.limit,
        args.bucket_names,
        args.exclude_names,
        args.include_names,
    )

    for result in skipped:
        if result["status"] == "failed":
            print(f"failed {result['bucket']}: {result['error']}")

    if not relocate_names and not skipped:
        if args.bucket_names is None:
            print(
                f"No buckets found in project {args.project} "
                f"(listed with prefix {args.list_prefix!r})"
            )
        else:
            print(f"No buckets from --buckets were found in project {args.project}")
        return 1

    mode_label = "DRY-RUN" if dry_run else "APPLY"
    print(
        f"[{mode_label}] Relocating {len(relocate_names)} bucket(s) in project "
        f"{args.project} from {args.source_location} to "
        f"{args.target_location} with {args.workers} worker(s)..."
    )

    if args.verbose:
        for result in skipped:
            if result["status"] != "skipped" or result.get("reason") in {
                "excluded",
                "not_in_include",
            }:
                continue
            location = result.get("location")
            location_type = result.get("location_type")
            print(
                f"  SKIP  {result['bucket']}: {result.get('reason', 'skipped')} "
                f"(location={location}, location_type={location_type})"
            )

    results: list[dict[str, Any]] = list(skipped)
    interrupted = False
    if relocate_names:
        executor = ProcessPoolExecutor(
            max_workers=args.workers,
            initializer=_ignore_worker_signals,
        )
        futures: dict[Any, str] = {}

        def _interrupt(_signum: int, _frame: object) -> None:
            nonlocal interrupted
            if interrupted:
                return
            interrupted = True
            print(
                "\nInterrupted. Queued buckets will not start. "
                "Waiting for in-progress relocation operations to complete.",
                flush=True,
            )
            for future in futures:
                future.cancel()

        previous_int = signal.signal(signal.SIGINT, _interrupt)
        previous_term = signal.signal(signal.SIGTERM, _interrupt)
        try:
            for name in relocate_names:
                if interrupted:
                    results.append(
                        {
                            "bucket": name,
                            "status": "skipped",
                            "reason": "interrupted",
                        }
                    )
                    continue
                futures[
                    executor.submit(
                        process_bucket,
                        name,
                        args.project,
                        dry_run,
                        args.poll_interval,
                        args.verbose,
                        args.source_location,
                        args.target_location,
                    )
                ] = name
            if interrupted:
                for future in futures:
                    future.cancel()
            for future in as_completed(futures):
                if future.cancelled():
                    results.append(
                        {
                            "bucket": futures[future],
                            "status": "skipped",
                            "reason": "interrupted",
                        }
                    )
                    continue
                try:
                    results.append(future.result())
                except CancelledError:
                    results.append(
                        {
                            "bucket": futures[future],
                            "status": "skipped",
                            "reason": "interrupted",
                        }
                    )
        finally:
            signal.signal(signal.SIGINT, previous_int)
            signal.signal(signal.SIGTERM, previous_term)
            executor.shutdown(wait=True, cancel_futures=True)

    results.sort(key=lambda result: result["bucket"])

    if args.output_json:
        with open(args.output_json, "w", encoding="utf-8") as fh:
            for result in results:
                fh.write(json.dumps(result) + "\n")
        print(f"Wrote results to {args.output_json}")

    summary_code = _print_summary(
        results,
        dry_run,
        args.source_location,
        args.target_location,
    )
    if interrupted:
        return 130
    return summary_code


if __name__ == "__main__":
    sys.exit(main())
