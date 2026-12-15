"""Optional shared HTTP execution for upstream transports."""
import math
import time
from datetime import datetime
from email.utils import parsedate_to_datetime

import httpx

from .contract import AttemptFailure, ProtocolError, StreamFailure
from .wire import dump, loads, object_json, read_body

def error_body(payload):
    try:
        return loads(payload), b"application/json"
    except ValueError:
        return payload.decode("utf-8", "replace"), b"text/plain; charset=utf-8"

def cooldown(headers, observed):
    value = headers.get("retry-after")
    try:
        delay = float(value)
    except (ValueError, TypeError):
        try:
            delay = max(0, parsedate_to_datetime(value).timestamp() - observed)
        except (ValueError, TypeError, OverflowError):
            return None
    return delay if math.isfinite(delay) and delay >= 0 else None

def failure(status, headers, body, account):
    """Classify an upstream response without exposing provider error text to clients."""
    error = body.get("error") if isinstance(body, dict) else None
    invalid = status in {400, 405, 413, 415, 422} or (
        400 <= status < 500 and status not in {401, 403, 404, 429}
        and isinstance(error, dict) and error.get("type") == "invalid_request_error")
    if invalid:
        kind, message, client_status, retryable = "rejection", "Upstream rejected the request", status, False
    elif account is not None and status in {401, 403, 429}:
        kind, message, client_status, retryable = "credential_unavailable", "Upstream credential is unavailable", (
            429 if status == 429 else 503), True
    else:
        kind, message, client_status, retryable = "target_failure", "Upstream request failed", status, (
            status in {408, 429} or status >= 500)
    return AttemptFailure(kind, message, status=status, client_status=client_status, diagnostics=body,
                          cooldown=cooldown(headers, time.time()) if status == 429 else None, retryable=retryable)

async def execute(upstream, path, payload, *, headers, account, stream, services, consume):
    """Send one projected request and translate its HTTP envelope."""
    if services.http is None:
        raise ProtocolError("transport has no HTTP service")
    if services.submitted is not None:
        services.submitted(payload)
    request = httpx.Request("POST", upstream.base_url.rstrip("/") + path,
                            content=dump(payload).encode(), headers=headers)
    # Always return after response headers. This lets the transport classify a
    # credential failure without waiting for a body, and bounds every body read
    # by the attempt deadline regardless of the client's requested mode.
    response = await services.http.send(request, stream=True)
    try:
        status, response_headers = response.status_code, response.headers
        if services.received is not None:
            services.received(status, response_headers)
        if not 200 <= status < 300:
            code = status if 400 <= status < 600 else 502
            # Credential availability and cooldown are decidable from headers. Other
            # classifications may depend on the provider error envelope, so consume
            # that body under the attempt deadline instead of guessing from status.
            body = None if account is not None and status in {401, 403, 429} else error_body(
                await read_body(response, upstream.max_bytes))[0]
            raise failure(code, response_headers, body, account)
        if stream:
            media_type = response_headers.get("content-type", "").partition(";")[0].strip().lower()
            if media_type not in {"text/event-stream", "text/plain"}:
                raise ProtocolError("upstream did not return an SSE stream")
            raw, result = await consume(response)
        else:
            raw = object_json(await read_body(response, upstream.max_bytes))
            result = await consume(raw)
        if services.observed is not None:
            services.observed(raw)
        return result
    except StreamFailure as exc:
        error = exc.body.get("error")
        invalid = isinstance(error, dict) and (error.get("type") == "invalid_request_error"
                                               or error.get("code") == "invalid_request_error")
        raise AttemptFailure("rejection" if invalid else "target_failure",
                             "Upstream rejected the request" if invalid else "Upstream request failed",
                             status=400 if invalid else 502, client_status=400 if invalid else 502,
                             diagnostics=exc.body, retryable=not invalid) from None
    except ProtocolError as exc:
        raise AttemptFailure("target_failure", "Upstream request failed", diagnostics=str(exc),
                             retryable=True) from None
    finally:
        await response.aclose()

async def get_json(upstream, path, *, headers, services):
    """Perform one bounded provider GET and return its JSON object."""
    if services.http is None:
        raise ProtocolError("transport has no HTTP service")
    response = await services.http.send(httpx.Request(
        "GET", upstream.base_url.rstrip("/") + path, headers=headers), stream=True)
    try:
        response.raise_for_status()
        return object_json(await read_body(response, upstream.max_bytes))
    finally:
        await response.aclose()

def catalog_limits(row):
    limits = row.get("limit")
    limits = limits if isinstance(limits, dict) else {}
    fields = {"context": ("context_window", "max_context_tokens"),
              "input": ("max_input_tokens",), "output": ("max_output_tokens",)}
    result = {}
    for key, aliases in fields.items():
        for value in (limits.get(key), *(row.get(name) for name in aliases)):
            if type(value) is int and value > 0:
                result[key] = value
                break
    return result


def parse_catalog(result):
    rows = result.get("data")
    if not isinstance(rows, list) or not all(isinstance(row, dict) and isinstance(row.get("id"), str) for row in rows):
        raise ProtocolError("invalid catalog")
    if result.get("has_more"):
        raise ProtocolError("incomplete catalog")
    catalog = {}
    for row in rows:
        catalog.setdefault(row["id"], {}).update(catalog_limits(row))
    return catalog

def parse_response_quota(headers, model, observed):
    remaining = headers.get("x-ratelimit-remaining-requests", "")
    if not remaining.isascii() or not remaining.isdigit() or len(remaining) > 18:
        return []
    value = headers.get("x-ratelimit-reset-requests")
    reset = None
    if value is not None:
        try:
            reset = float(value)
        except (ValueError, TypeError):
            try:
                reset = datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
            except (ValueError, AttributeError, OverflowError):
                return []
        if not math.isfinite(reset) or reset < 0:
            return []
        if reset < 1_000_000_000:
            reset += observed
    return [(model, int(remaining), reset), ("", int(remaining), reset)]

def parse_quota(result):
    rows = result.get("buckets")
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ProtocolError("invalid quota buckets")
    return rows
