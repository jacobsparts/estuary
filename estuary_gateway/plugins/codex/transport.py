"""Managed Codex transport using device enrollment and forced Responses SSE."""
import asyncio
import base64
import copy
from datetime import datetime
import logging
import re
import time
import uuid

import httpx

from estuary_gateway.transports.contract import (AccountCheckbox, AttemptFailure, Capabilities, Interaction, ProjectionError, ProtocolError,
                       ProviderAction, Roster, StreamFailure)
from estuary_gateway.transports.http import catalog_limits, cooldown, error_body, failure
from estuary_gateway.transports.responses import read_stream
from estuary_gateway.transports.wire import dump, loads, read_body

ISSUER = "https://auth.openai.com"
CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
DEVICE_CODE_URL = ISSUER + "/api/accounts/deviceauth/usercode"
DEVICE_TOKEN_URL = ISSUER + "/api/accounts/deviceauth/token"
TOKEN_URL = ISSUER + "/oauth/token"
DEVICE_URL = ISSUER + "/codex/device"
DEVICE_CALLBACK = ISSUER + "/deviceauth/callback"
RESPONSES_URL = "https://chatgpt.com/backend-api/codex/responses"
MODELS_URL = "https://chatgpt.com/backend-api/codex/models"
USAGE_URL = "https://chatgpt.com/backend-api/wham/usage"
DEFAULT_CLIENT_VERSION = "0.177.4"
VERSION_URL = "https://registry.npmjs.org/@openai/codex/latest"
VERSION_REFRESH_INTERVAL_S = 86400
FIRST_EVENT_TIMEOUT_S = 60
PROGRESS_TIMEOUT_S = 30
MAINTENANCE_INTERVAL_S = 60
USAGE_REFRESH_INTERVAL_S = 3600
CREDIT_REFRESH_INTERVAL_S = 12 * 3600
STAGGER_PERIOD_S = 5 * 3600
STAGGER_MODEL = "gpt-5.6-luna"
RESET_EXPIRY_S = 600
RESET_MIN_WINDOW_S = 86400
logger = logging.getLogger(__name__)
REFRESH_WINDOW_S = 300
MAX_REFRESH_AGE_S = 8 * 86400
ENROLLMENT_TTL_S = 900
WINDOW_NAMES = ("primary", "secondary")
RESET_CREDITS_URL = "https://chatgpt.com/backend-api/wham/rate-limit-reset-credits"
CONSUME_RESET_URL = RESET_CREDITS_URL + "/consume"
RESET_ACTION = "apply_reset_credit"
REFRESH_ACTION = "refresh_provider_data"
RESET_AUTOMATION = "reset_automation"

def _version_key(value):
    if isinstance(value, str) and re.fullmatch(r"(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})", value):
        return tuple(map(int, value.split(".")))
    return ()

def _number(value, *, integer=False):
    if type(value) not in (int, float) or value != value or value in (float("inf"), float("-inf")):
        return None
    return int(value) if integer else float(value)

def _window(bucket, used, reset, window):
    used, reset, window = _number(used), _number(reset), _number(window)
    if used is None or not 0 <= used <= 100:
        return None
    return {"bucket": bucket, "used_percent": used, "reset": reset, "window_s": window}

def _timestamp(value):
    """Normalize numeric or timezone-aware ISO-8601 provider timestamps."""
    if type(value) in (int, float) and value == value and value not in (float("inf"), float("-inf")):
        return float(value)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed.timestamp() if parsed.tzinfo else None
    return None

def _available_expirations(payload, now):
    """Return usable Codex rate-limit reset credit expiries."""
    credits = payload.get("credits") if isinstance(payload, dict) else None
    expirations = []
    for credit in credits if isinstance(credits, list) else ():
        if not isinstance(credit, dict):
            continue
        expires_at = _timestamp(credit.get("expires_at"))
        if (credit.get("status") == "available" and credit.get("reset_type") == "codex_rate_limits"
                and expires_at is not None and expires_at > now):
            expirations.append(expires_at)
    return expirations

def _public_credits(payload, now):
    """Project cached inventory to safe display data without provider identifiers."""
    result = []
    credits = payload.get("credits") if isinstance(payload, dict) else None
    for credit in credits if isinstance(credits, list) else ():
        if not isinstance(credit, dict):
            continue
        expires_at = _timestamp(credit.get("expires_at"))
        result.append({"status": credit.get("status") if isinstance(credit.get("status"), str) else "unknown",
                       "reset_type": credit.get("reset_type") if isinstance(credit.get("reset_type"), str) else None,
                       "expires_at": expires_at, "expired": expires_at is None or expires_at <= now})
    return result

def blocked_until(value):
    """Return an explicit transport exhaustion deadline, never a derived percentage."""
    seconds = _number(value)
    return time.time() + seconds if seconds is not None and seconds > 0 else None

def header_blocked_until(headers):
    value = headers.get("x-codex-rate-limit-reset-after-seconds")
    try:
        return blocked_until(value) if value is not None else None
    except (TypeError, ValueError):
        return None

def usage_windows(payload):
    """Normalize the provider's display windows without deriving entitlement."""
    if not isinstance(payload, dict):
        raise ProtocolError("provider usage returned a non-object JSON body")
    rows = []
    groups = [("codex", payload.get("rate_limit")),
              ("code_review", payload.get("code_review_rate_limit"))]
    additional = payload.get("additional_rate_limits")
    if isinstance(additional, list):
        groups.extend((str(item.get("metered_feature") or item.get("limit_name") or f"additional_{index}"),
                       item.get("rate_limit"))
                      for index, item in enumerate(additional) if isinstance(item, dict))
    for prefix, details in groups:
        if not isinstance(details, dict):
            continue
        for name in ("primary_window", "secondary_window"):
            value = details.get(name)
            if not isinstance(value, dict):
                continue
            row = _window(f"{prefix}_{name.removesuffix('_window')}", value.get("used_percent"),
                          value.get("reset_at"), value.get("limit_window_seconds"))
            if row is not None:
                rows.append(row)
    return rows

def header_windows(headers):
    rows = []
    for name in WINDOW_NAMES:
        used = headers.get(f"x-codex-{name}-used-percent")
        try:
            used = float(used) if used is not None else None
        except (TypeError, ValueError):
            used = None
        window = headers.get(f"x-codex-{name}-window-minutes")
        reset = headers.get(f"x-codex-{name}-reset-at")
        try:
            window = float(window) * 60 if window is not None else None
            reset = float(reset) if reset is not None else None
        except (TypeError, ValueError):
            continue
        row = _window(f"codex_{name}", used, reset, window)
        if row is not None:
            rows.append(row)
    return rows

def stream_blocked_until(event):
    return blocked_until(event.get("rate_limit_reset_at")) if isinstance(event, dict) else None

def stream_windows(event):
    rows = []
    details = event.get("rate_limits") if isinstance(event, dict) else None
    if not isinstance(details, dict):
        return rows
    prefix = event.get("metered_limit_name") or event.get("limit_name") or "codex"
    for name in WINDOW_NAMES:
        value = details.get(name)
        if not isinstance(value, dict):
            continue
        row = _window(f"{prefix}_{name}", value.get("used_percent"), value.get("reset_at"),
                      _number(value.get("window_minutes")) * 60 if _number(value.get("window_minutes")) is not None else None)
        if row is not None:
            rows.append(row)
    return rows

def _uuid7():
    value = ((int(time.time() * 1000) & ((1 << 48) - 1)) << 80) | (0x7 << 76)
    return str(uuid.UUID(int=value | (uuid.uuid4().int & ((1 << 62) - 1))))

def _identity(token):
    try:
        parts = token.split(".")
        if len(parts) != 3 or not all(parts):
            raise ValueError
        claims = loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
        auth = claims["https://api.openai.com/auth"]
        account_id = auth["chatgpt_account_id"]
        if not isinstance(account_id, str) or not account_id:
            raise ValueError
    except (ValueError, TypeError, KeyError, UnicodeDecodeError):
        raise ValueError("invalid provider identity token") from None
    profile = claims.get("https://api.openai.com/profile")
    email = claims.get("email") or (profile.get("email") if isinstance(profile, dict) else None)
    plan = auth.get("chatgpt_plan_type")
    expiry = claims.get("exp")
    return {"account_id": account_id, "email": email if isinstance(email, str) and email else None,
            "plan": plan if isinstance(plan, str) else None,
            "expires_at": expiry if type(expiry) in (int, float) else None}

def _repair_result(events: list[dict]) -> dict:
    response = None
    text = []
    calls = {}
    call_order = []
    aliases = {}
    pending_arguments = {}

    def find_call(*identifiers):
        for identifier in identifiers:
            if identifier is not None and identifier in calls:
                return identifier
            if identifier is not None and identifier in aliases:
                return aliases[identifier]
        return None

    def add_call(item):
        item = dict(item)
        identifiers = (item.get("id"), item.get("call_id"))
        key = find_call(*identifiers)
        if key is None:
            key = next((value for value in identifiers if value), None)
            key = key or "call_" + uuid.uuid4().hex
            calls[key] = {"type": "function_call"}
            call_order.append(key)
        existing_arguments = calls[key].get("arguments", "")
        calls[key].update(item)
        calls[key]["type"] = "function_call"
        if not calls[key].get("arguments") and existing_arguments:
            calls[key]["arguments"] = existing_arguments
        for identifier in identifiers:
            if identifier is not None:
                aliases[identifier] = key
        for identifier in identifiers:
            if identifier in pending_arguments:
                calls[key]["arguments"] = pending_arguments.pop(identifier)
                break
        calls[key].setdefault("call_id", str(item.get("call_id") or key))
        calls[key].setdefault("name", "")
        calls[key].setdefault("arguments", "")
        return key

    def append_arguments(identifier, delta):
        key = find_call(identifier)
        if key is None:
            pending_arguments[identifier] = pending_arguments.get(identifier, "") + delta
        else:
            calls[key]["arguments"] = str(calls[key].get("arguments") or "") + delta

    def set_arguments(identifier, arguments):
        key = find_call(identifier)
        if key is None:
            pending_arguments[identifier] = arguments
        else:
            calls[key]["arguments"] = arguments

    for event in events:
        event_type = event.get("type")
        if event_type == "response.output_text.delta":
            text.append(str(event.get("delta", "")))
        elif event_type in ("response.output_item.added", "response.output_item.done"):
            item = event.get("item") or {}
            if item.get("type") == "function_call":
                add_call(item)
        elif event_type == "response.function_call_arguments.delta":
            identifier = event.get("item_id") or event.get("call_id")
            if identifier is not None:
                append_arguments(identifier, str(event.get("delta", "")))
        elif event_type == "response.function_call_arguments.done":
            identifier = event.get("item_id") or event.get("call_id")
            arguments = event.get("arguments")
            if identifier is not None and isinstance(arguments, str):
                set_arguments(identifier, arguments)
        if event_type in ("response.completed", "response.incomplete", "response.failed"):
            value = event.get("response")
            if isinstance(value, dict):
                response = dict(value)

    response = response or {}
    output = response.get("output")
    if not isinstance(output, list):
        output = []

    merged_output = []
    seen_calls = set()
    for item in output:
        if isinstance(item, dict) and item.get("type") == "function_call":
            key = find_call(item.get("id"), item.get("call_id"))
            if key is not None:
                merged = dict(item)
                tracked = calls[key]
                for name, value in tracked.items():
                    if name not in merged or (not merged[name] and value):
                        merged[name] = value
                if tracked.get("arguments"):
                    merged["arguments"] = tracked["arguments"]
                item = merged
                seen_calls.add(key)
        merged_output.append(item)

    if not merged_output and text:
        merged_output.append({
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "".join(text)}],
        })
    for key in call_order:
        if key not in seen_calls:
            merged_output.append(calls[key])
    response["output"] = merged_output
    response.setdefault("status", "completed")
    return response


def _promote_system(payload, items):
    if len(items) < 2 or payload.get("instructions") not in (None, ""):
        return
    first = items[0]
    if not isinstance(first, dict) or first.get("role") != "system" or first.get("type", "message") != "message":
        return
    text = first.get("content")
    if isinstance(text, list) and all(
            isinstance(b, dict) and b.get("type") == "input_text" and isinstance(b.get("text"), str)
            for b in text):
        text = "\n\n".join(b["text"] for b in text)
    if isinstance(text, str) and text.strip():
        payload["instructions"] = text
        items.pop(0)

class _LoopGuard:
    """Look for exact cycles in a bounded window of one output text part."""
    def __init__(self):
        self.part = None
        self.tail = ""
        self.pending = 0

    def check(self, part, delta):
        if self.part != part:
            self.part = part
            self.tail = ""
            self.pending = 0
        offset = 0
        while offset < len(delta):
            size = min(len(delta) - offset, 1024 - self.pending)
            self.tail = (self.tail + delta[offset:offset + size])[-8192:]
            offset += size
            self.pending += size
            if self.pending == 1024:
                self.pending = 0
                if len(self.tail) == 8192:
                    # A cycle of at most 1024 characters must repeat the first
                    # 1024 characters at its next boundary. Verify the entire span.
                    period = self.tail.find(self.tail[:1024], 1, 2048)
                    if (period > 0 and "\n" in self.tail and self.tail.strip()
                            and self.tail[period:] == self.tail[:-period]):
                        raise AttemptFailure("target_failure", "Codex repeated output text",
                                             diagnostics=f"Exact output loop: period {period} over 8192 characters",
                                             retryable=True)

class Plugin:
    """Application-lifetime adapter; all attempt state is request-local."""

    transport_api_version = 1
    capabilities = Capabilities(auth=("managed",), proxy=True, http=True, catalog=True, managed=True,
                                availability=True)
    async_selection_strategies = {"reset-aware": "select_reset_aware"}

    def __init__(self):
        self.db = None
        self.client_version = DEFAULT_CLIENT_VERSION
        self._version_task = None
        self._background_tasks = ()
        self.session_id = _uuid7()
        self._locks = {}
        self._credit_locks = {}

    async def startup(self, database):
        self.db = database
        database.executescript("""
            CREATE TABLE IF NOT EXISTS codex_private_client_version (
                id INTEGER PRIMARY KEY CHECK (id = 1), version TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS codex_private_accounts (
                account_id TEXT PRIMARY KEY, provider_account_id TEXT NOT NULL, email TEXT, plan TEXT,
                access_token TEXT NOT NULL, refresh_token TEXT NOT NULL, id_token TEXT,
                expires_at REAL, last_refresh REAL NOT NULL, invalid INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS codex_private_enrollments (
                account_id TEXT PRIMARY KEY, interaction_id TEXT NOT NULL UNIQUE, device_auth_id TEXT NOT NULL,
                user_code TEXT NOT NULL, stage TEXT NOT NULL, authorization_code TEXT, code_verifier TEXT,
                expires_at REAL NOT NULL, reconnect INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS codex_private_reset_credits (
                account_id TEXT PRIMARY KEY, fetched_at REAL NOT NULL, available_count INTEGER NOT NULL,
                credits TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS codex_private_usage (
                account_id TEXT PRIMARY KEY, fetched_at REAL NOT NULL, payload TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS codex_private_reset_automation (
                account_id TEXT PRIMARY KEY, enabled INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS codex_private_reset_spends (
                account_id TEXT NOT NULL, redeem_request_id TEXT PRIMARY KEY, started_at REAL NOT NULL,
                completed_at REAL, outcome TEXT NOT NULL);
        """)

        self._remember_version(DEFAULT_CLIENT_VERSION)
        self._version_task = asyncio.create_task(self._poll_client_version())

    def _remember_version(self, candidate):
        with self.db:
            row = self.db.execute("SELECT version FROM codex_private_client_version WHERE id=1").fetchone()
            version = max(self.client_version, candidate, row[0] if row else None, key=_version_key)
            if row is None or row[0] != version:
                self.db.execute("INSERT INTO codex_private_client_version VALUES(1, ?) "
                                "ON CONFLICT(id) DO UPDATE SET version=excluded.version", (version,))
        self.client_version = version

    async def _check_client_version(self, http):
        try:
            async with asyncio.timeout(10):
                async with http.stream("GET", VERSION_URL, headers={"accept": "application/json"}) as response:
                    response.raise_for_status()
                    release = self._object(await read_body(response, 1024 * 1024))
            version = release.get("version")
            if not _version_key(version):
                raise ProtocolError("registry returned an invalid stable version")
            self._remember_version(version)
        except (httpx.HTTPError, ProtocolError, TimeoutError):
            logger.warning("Codex version check failed; keeping %s", self.client_version)

    async def _poll_client_version(self):
        # This public metadata request must not carry account headers or credentials.
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as http:
            while True:
                await self._check_client_version(http)
                await asyncio.sleep(VERSION_REFRESH_INTERVAL_S)

    def start_background(self, rosters: Roster):
        self._background_tasks = (
            asyncio.create_task(self._maintenance_loop(rosters), name="codex-maintenance"),
            asyncio.create_task(self._stagger_loop(rosters), name="codex-stagger"),
        )

    def _cached_usage(self, account_id):
        row = self.db.execute("SELECT fetched_at,payload FROM codex_private_usage WHERE account_id=?",
                              (account_id,)).fetchone()
        if row is None:
            return 0, []
        snapshot = loads(row[1])
        # Older snapshots stored the original usage response rather than normalized rows.
        return row[0], snapshot if isinstance(snapshot, list) else usage_windows(snapshot)

    def _save_usage(self, account_id, rows, *, replace=False):
        if not rows or self._stored(account_id) is None:
            return
        merged = {} if replace else {row["bucket"]: row for row in self._cached_usage(account_id)[1]}
        merged.update((row["bucket"], row) for row in rows)
        with self.db:
            self.db.execute("INSERT INTO codex_private_usage VALUES (?,?,?) ON CONFLICT(account_id) "
                            "DO UPDATE SET fetched_at=excluded.fetched_at,payload=excluded.payload",
                            (account_id, time.time(), dump(list(merged.values()))))

    def _usable(self, roster):
        return tuple(entry for entry in roster
                     if (row := self._stored(entry[0].id)) is not None and not row["invalid"])

    def _auto_enabled(self, account_id):
        row = self.db.execute("SELECT enabled FROM codex_private_reset_automation WHERE account_id=?",
                              (account_id,)).fetchone()
        return bool(row and row[0])

    async def _maintenance_loop(self, rosters):
        while True:
            await self._maintenance_pass(rosters)
            await asyncio.sleep(MAINTENANCE_INTERVAL_S)

    async def _maintenance_pass(self, rosters):
        for name in rosters():
            for account, upstream, services in self._usable(rosters().get(name, ())):
                async with self._credit_lock(account.id):
                    for operation, fetched_at, interval in (
                        (self._usage, self._cached_usage(account.id)[0], USAGE_REFRESH_INTERVAL_S),
                        (self._credits, (self._inventory(account.id) or {}).get("fetched_at", 0),
                         CREDIT_REFRESH_INTERVAL_S),
                    ):
                        if time.time() - fetched_at < interval:
                            continue
                        try:
                            async with asyncio.timeout(20):
                                await operation(account, services, upstream)
                        except (AttemptFailure, ProtocolError, httpx.HTTPError, TimeoutError):
                            logger.warning("Codex %s refresh failed", operation.__name__.lstrip("_"))
            await self._automatic_reset(lambda: self._usable(rosters().get(name, ())))

    def _first_fill(self, entries, now):
        normal, reserve = [], []
        for index, (account, _, _) in enumerate(entries):
            windows = sorted((row["reset"], 100 - row["used_percent"])
                             for row in self._cached_usage(account.id)[1]
                             if row["reset"] is not None and row["reset"] > now)
            if not windows:
                continue
            reset, remaining = next(window for i, window in enumerate(windows)
                                    if all(other > window[1] for _, other in windows[i+1:]))
            if remaining <= 0:
                continue
            expiry = min(_available_expirations(self._inventory(account.id), now), default=reset)
            (normal if remaining > 5 else reserve).append((min(reset, expiry), remaining, index))
        ranked = normal or reserve
        return entries[min(ranked)[2]][0] if ranked else None

    async def select_reset_aware(self, entries, *, single):
        entries = self._usable(entries)
        if single or not entries:
            return entries[0][0] if entries else None
        for force in (False, True):
            usable = []
            for entry in entries:
                account, upstream, services = entry
                try:
                    async with self._credit_lock(account.id):
                        fetched, _ = self._cached_usage(account.id)
                        if force or time.time() - fetched >= USAGE_REFRESH_INTERVAL_S:
                            async with asyncio.timeout(20):
                                await self._usage(account, services, upstream)
                except (AttemptFailure, ProtocolError, httpx.HTTPError, TimeoutError):
                    continue
                usable.append(entry)
            selected = self._first_fill(usable, time.time())
            if selected is not None:
                return selected
        return None

    def _reset_candidate(self, entries, now, *, expiring):
        limits = {}
        if not expiring:
            for account, _, _ in entries:
                _, rows = self._cached_usage(account.id)
                active = [row for row in rows if row["reset"] is not None and row["reset"] > now]
                codex = [(row["window_s"], 100 - row["used_percent"]) for row in active
                         if row["bucket"].startswith("codex_") and row["window_s"] is not None]
                if not codex or max(codex)[1] > 5:
                    return None
                windows = sorted((row["reset"], 100 - row["used_percent"]) for row in active)
                limits[account.id] = next(reset for index, (reset, remaining) in enumerate(windows)
                                          if all(other > remaining for _, other in windows[index + 1:]))
        candidates = []
        for account, _, _ in entries:
            if not self._auto_enabled(account.id):
                continue
            if not expiring and limits[account.id] <= now + RESET_MIN_WINDOW_S:
                continue
            for expiry in _available_expirations(self._inventory(account.id), now):
                if not expiring or expiry <= now + RESET_EXPIRY_S:
                    candidates.append((expiry, account.id))
        return min(candidates)[1] if candidates else None

    async def _automatic_reset(self, roster):
        try:
            async with asyncio.timeout(60):
                for expiring in (True, False):
                    entries = roster()
                    candidate = self._reset_candidate(entries, time.time(), expiring=expiring)
                    if candidate is None:
                        continue
                    if not expiring:
                        # Require a fresh observation for every still-valid pool member.
                        checked = set()
                        for account, upstream, services in entries:
                            async with self._credit_lock(account.id):
                                try:
                                    await self._usage(account, services, upstream)
                                except (AttemptFailure, ProtocolError):
                                    if account.id in {entry[0].id for entry in roster()}:
                                        raise
                                else:
                                    checked.add(account.id)
                        entries = roster()
                        if any(entry[0].id not in checked for entry in entries):
                            return
                        candidate = self._reset_candidate(entries, time.time(), expiring=False)
                        if candidate is None:
                            return
                    account, upstream, services = next(entry for entry in entries if entry[0].id == candidate)
                    async with self._credit_lock(account.id):
                        if not self._auto_enabled(account.id) or not any(entry[0].id == candidate for entry in roster()):
                            return
                        result = await self._spend_locked(
                            account, services, upstream,
                            accept=lambda _, now: self._reset_candidate(roster(), now, expiring=expiring) == candidate)
                    if result["spent"]:
                        return
        except (AttemptFailure, ProtocolError, httpx.HTTPError, TimeoutError, ValueError):
            logger.warning("Codex automatic reset did not complete")

    async def _stagger_loop(self, rosters):
        def accounts():
            return {account.id: (account, upstream, services)
                    for roster in rosters().values() for account, upstream, services in self._usable(roster)}

        while True:
            scheduled = tuple(accounts())
            if not scheduled:
                await asyncio.sleep(MAINTENANCE_INTERVAL_S)
                continue
            for account_id in scheduled:
                await asyncio.sleep(STAGGER_PERIOD_S / len(scheduled))
                if (entry := accounts().get(account_id)) is not None:
                    await self._stagger_ping(*entry)

    async def _stagger_ping(self, account, upstream, services):
        try:
            async with asyncio.timeout(30):
                await self.infer({"input": "Reply only 'ok'", "store": False}, STAGGER_MODEL,
                                 upstream, account, False, asyncio.get_running_loop().time() + 30,
                                 None, services)
        except (AttemptFailure, ProtocolError, httpx.HTTPError, TimeoutError):
            logger.warning("Codex staggered inference ping failed")

    async def shutdown(self):
        for task in self._background_tasks:
            task.cancel()
        await asyncio.gather(*self._background_tasks, return_exceptions=True)
        self._background_tasks = ()
        if self._version_task is not None:
            self._version_task.cancel()
            await asyncio.gather(self._version_task, return_exceptions=True)
            self._version_task = None
        self._locks.clear()
        self._credit_locks.clear()

    def _lock(self, account_id):
        return self._locks.setdefault(account_id, asyncio.Lock())

    def _credit_lock(self, account_id):
        return self._credit_locks.setdefault(account_id, asyncio.Lock())

    @staticmethod
    def _require_http(services):
        if services.http is None:
            raise ProtocolError("transport has no HTTP service")

    @staticmethod
    async def _raw(method, url, services, *, headers, content=b"", limit=1024 * 1024):
        Plugin._require_http(services)
        response = await services.http.send(httpx.Request(method, url, content=content, headers=headers), stream=True)
        try:
            return response.status_code, response.headers, await read_body(response, limit)
        finally:
            await response.aclose()

    @staticmethod
    def _object(raw):
        try:
            result = loads(raw)
        except (ValueError, UnicodeDecodeError):
            raise ProtocolError("provider returned invalid JSON") from None
        if not isinstance(result, dict):
            raise ProtocolError("provider returned a non-object JSON body")
        return result

    def _stored(self, account_id):
        row = self.db.execute("""SELECT provider_account_id,email,plan,access_token,refresh_token,id_token,
                                 expires_at,last_refresh,invalid FROM codex_private_accounts WHERE account_id=?""",
                              (account_id,)).fetchone()
        if row is None:
            return None
        return dict(zip(("provider_account_id", "email", "plan", "access_token", "refresh_token", "id_token",
                         "expires_at", "last_refresh", "invalid"), row))

    def _auth_headers(self, content_type):
        return {"accept": "application/json", "originator": "codex_cli_rs",
                "user-agent": "codex_cli_rs/" + self.client_version, "content-type": content_type}

    def _headers(self, row, accept):
        return {"authorization": "Bearer " + row["access_token"], "content-type": "application/json",
                "openai-beta": "responses=experimental", "originator": "codex_cli_rs",
                "user-agent": "codex_cli_rs/" + self.client_version, "session_id": self.session_id,
                "version": self.client_version, "accept": accept,
                "chatgpt-account-id": row["provider_account_id"]}

    @staticmethod
    def _credential_failure(status=401, headers=None):
        return AttemptFailure("credential_unavailable", "Upstream credential is unavailable", status=status,
                              client_status=429 if status == 429 else 503,
                              cooldown=cooldown(headers, time.time()) if headers and status == 429 else None,
                              retryable=True)

    def _invalidate(self, account_id):
        with self.db:
            self.db.execute("UPDATE codex_private_accounts SET invalid=1 WHERE account_id=?", (account_id,))

    async def _token(self, account_id, services, *, force=False, observed=None):
        if self.db is None:
            raise ProtocolError("transport has not started")
        async with self._lock(account_id):
            row = self._stored(account_id)
            if row is None or row["invalid"]:
                raise self._credential_failure()
            now = time.time()
            if not force and not (row["expires_at"] is not None and row["expires_at"] <= now + REFRESH_WINDOW_S
                                  or row["expires_at"] is None and row["last_refresh"] < now - MAX_REFRESH_AGE_S):
                return row
            if force and observed is not None and row["access_token"] != observed:
                return row
            payload = {"client_id": CLIENT_ID, "grant_type": "refresh_token",
                       "refresh_token": row["refresh_token"]}
            try:
                status, headers, raw = await self._raw(
                    "POST", TOKEN_URL, services, content=dump(payload).encode(),
                    headers=self._auth_headers("application/json"))
                if not 200 <= status < 300:
                    if status in (401, 403):
                        self._invalidate(account_id)
                    raise self._credential_failure(status, headers)
                result = self._object(raw)
                access = result.get("access_token")
                if not isinstance(access, str) or not access:
                    raise ProtocolError("refresh returned no access token")
                identity = _identity(access)
                id_token = result.get("id_token")
                if id_token is not None and (not isinstance(id_token, str)
                                             or _identity(id_token)["account_id"] != row["provider_account_id"]):
                    raise ProtocolError("refresh changed provider identity")
                if identity["account_id"] != row["provider_account_id"]:
                    raise ProtocolError("refresh changed provider identity")
                refresh = result.get("refresh_token")
                with self.db:
                    self.db.execute("""UPDATE codex_private_accounts SET access_token=?,refresh_token=?,id_token=?,
                                       email=?,plan=?,expires_at=?,last_refresh=?,invalid=0 WHERE account_id=?""",
                                    (access, refresh if isinstance(refresh, str) and refresh else row["refresh_token"],
                                     id_token if isinstance(id_token, str) else row["id_token"],
                                     identity["email"] or row["email"], identity["plan"] or row["plan"],
                                     identity["expires_at"], time.time(), account_id))
                return self._stored(account_id)
            except asyncio.CancelledError:
                raise
            except AttemptFailure:
                raise
            except (httpx.HTTPError, ProtocolError, ValueError, TypeError):
                self._invalidate(account_id)
                raise self._credential_failure() from None

    async def enroll(self, upstream, account, services, *, interaction_id, reconnect):
        status, _, raw = await self._raw(
            "POST", DEVICE_CODE_URL, services, content=dump({"client_id": CLIENT_ID}).encode(),
            headers=self._auth_headers("application/json"))
        if not 200 <= status < 300:
            raise ValueError("device enrollment could not be started")
        result = self._object(raw)
        device_id, code = result.get("device_auth_id"), result.get("user_code", result.get("usercode"))
        if not all(isinstance(value, str) and value for value in (device_id, code)):
            raise ValueError("device enrollment returned an invalid response")
        with self.db:
            self.db.execute("DELETE FROM codex_private_enrollments WHERE account_id=?", (account.id,))
            self.db.execute("""INSERT INTO codex_private_enrollments
                (account_id,interaction_id,device_auth_id,user_code,stage,expires_at,reconnect)
                VALUES(?,?,?,?,'link',?,?)""",
                            (account.id, interaction_id, device_id, code, time.time() + ENROLLMENT_TTL_S,
                             int(reconnect)))
        return Interaction("link", "Open the provider page to authorize this device.", url=DEVICE_URL,
                           ttl_s=ENROLLMENT_TTL_S)

    def _enrollment(self, account_id, interaction_id):
        row = self.db.execute("""SELECT device_auth_id,user_code,stage,authorization_code,code_verifier,expires_at
                                 FROM codex_private_enrollments WHERE account_id=? AND interaction_id=?""",
                              (account_id, interaction_id)).fetchone()
        if row is None or row[5] <= time.time():
            raise ValueError("Enrollment expired or is no longer active")
        return row

    async def continue_enrollment(self, upstream, account, services, *, interaction_id, value):
        device_id, code, stage, authorization, verifier, _ = self._enrollment(account.id, interaction_id)
        if stage == "link":
            with self.db:
                self.db.execute("UPDATE codex_private_enrollments SET stage='code' WHERE account_id=? AND interaction_id=?",
                                (account.id, interaction_id))
            return Interaction("code", "Enter this one-time code on the provider page.", code=code,
                               ttl_s=ENROLLMENT_TTL_S)
        if stage == "code":
            status, _, raw = await self._raw(
                "POST", DEVICE_TOKEN_URL, services,
                content=dump({"device_auth_id": device_id, "user_code": code}).encode(),
                headers=self._auth_headers("application/json"))
            if status in (403, 404):
                return Interaction("wait", "Authorization is still pending.", ttl_s=ENROLLMENT_TTL_S)
            if not 200 <= status < 300:
                raise ValueError("device authorization failed")
            result = self._object(raw)
            authorization, verifier = result.get("authorization_code"), result.get("code_verifier")
            if not all(isinstance(item, str) and item for item in (authorization, verifier)):
                raise ValueError("device authorization returned an invalid response")
            with self.db:
                self.db.execute("""UPDATE codex_private_enrollments SET stage='exchange',authorization_code=?,
                                   code_verifier=? WHERE account_id=? AND interaction_id=?""",
                                (authorization, verifier, account.id, interaction_id))
        form = str(httpx.QueryParams({
            "grant_type": "authorization_code", "code": authorization,
            "redirect_uri": DEVICE_CALLBACK, "client_id": CLIENT_ID, "code_verifier": verifier,
        })).encode()
        status, _, raw = await self._raw(
            "POST", TOKEN_URL, services, content=form,
            headers=self._auth_headers("application/x-www-form-urlencoded"))
        if not 200 <= status < 300:
            raise ValueError("device authorization exchange failed")
        result = self._object(raw)
        tokens = [result.get(name) for name in ("id_token", "access_token", "refresh_token")]
        if not all(isinstance(token, str) and token for token in tokens):
            raise ValueError("device authorization returned incomplete credentials")
        id_token, access, refresh = tokens
        id_identity, access_identity = _identity(id_token), _identity(access)
        if id_identity["account_id"] != access_identity["account_id"]:
            raise ValueError("device authorization returned inconsistent identities")
        async with self._lock(account.id):
            existing = self._stored(account.id)
            if existing is not None and existing["provider_account_id"] != id_identity["account_id"]:
                raise ValueError("Reconnect returned a different provider account")
            with self.db:
                self.db.execute("""INSERT INTO codex_private_accounts
                    (account_id,provider_account_id,email,plan,access_token,refresh_token,id_token,expires_at,last_refresh,invalid)
                    VALUES(?,?,?,?,?,?,?,?,?,0) ON CONFLICT(account_id) DO UPDATE SET
                    provider_account_id=excluded.provider_account_id,email=excluded.email,plan=excluded.plan,
                    access_token=excluded.access_token,refresh_token=excluded.refresh_token,id_token=excluded.id_token,
                    expires_at=excluded.expires_at,last_refresh=excluded.last_refresh,invalid=0""",
                                (account.id, id_identity["account_id"], id_identity["email"], id_identity["plan"],
                                 access, refresh, id_token, access_identity["expires_at"], time.time()))
                self.db.execute("DELETE FROM codex_private_enrollments WHERE account_id=? AND interaction_id=?",
                                (account.id, interaction_id))
        return None

    async def cancel_enrollment(self, upstream, account, services, *, interaction_id):
        with self.db:
            self.db.execute("DELETE FROM codex_private_enrollments WHERE account_id=? AND interaction_id=?",
                            (account.id, interaction_id))

    async def inspect(self, upstream, account, services):
        snapshot = self.cached_provider(account)
        if snapshot is None:
            raise ValueError("Managed account is not enrolled")
        return snapshot[0]

    def cached_provider(self, account):
        row = self._stored(account.id)
        if row is None:
            return None
        now = time.time()
        inventory = self._inventory(account.id) or {"fetched_at": None, "available_count": 0, "credits": []}
        credits = _public_credits(inventory, now)
        details = {"status": "invalid" if row["invalid"] else "active", "email": row["email"], "plan": row["plan"],
                "expires_at": row["expires_at"], "last_refresh": row["last_refresh"],
                "reset_credits": {"fetched_at": inventory["fetched_at"],
                                  "available_count": inventory["available_count"],
                                  "credits": credits},
                "expirations": [{"label": "Reset credit", "state": credit["status"],
                                 "expires_at": credit["expires_at"], "expired": credit["expired"],
                                 "available": credit["reset_type"] == "codex_rate_limits"
                                              and credit["status"] == "available" and not credit["expired"]}
                                for credit in credits]}
        return details, self._provider_actions(inventory, now)

    async def remove(self, upstream, account, services):
        async with self._credit_lock(account.id), self._lock(account.id):
            with self.db:
                self.db.execute("DELETE FROM codex_private_enrollments WHERE account_id=?", (account.id,))
                for table in ("codex_private_reset_credits", "codex_private_reset_spends",
                              "codex_private_reset_automation", "codex_private_usage"):
                    self.db.execute(f"DELETE FROM {table} WHERE account_id=?", (account.id,))
                self.db.execute("DELETE FROM codex_private_accounts WHERE account_id=?", (account.id,))

    async def catalog(self, upstream, account, services):
        if account is None:
            raise ProtocolError("managed catalog requires an account")
        row = await self._token(account.id, services)
        for replay in range(2):
            status, headers, raw = await self._raw(
                "GET", MODELS_URL + "?client_version=" + self.client_version, services,
                headers=self._headers(row, "application/json"), limit=upstream.max_bytes)
            if services.received is not None:
                services.received(status, headers)
            if status == 401 and replay == 0:
                row = await self._token(account.id, services, force=True, observed=row["access_token"])
                continue
            if not 200 <= status < 300:
                raise ProtocolError("provider catalog request failed")
            result = self._object(raw)
            models = result.get("models")
            if not isinstance(models, list) or result.get("has_more"):
                raise ProtocolError("provider catalog is incomplete")
            if not all(isinstance(model, dict) and isinstance(model.get("slug"), str) for model in models):
                raise ProtocolError("provider catalog is invalid")
            return {model["slug"]: catalog_limits(model) for model in models
                    if model.get("visibility") == "list"}
        raise ProtocolError("provider catalog authentication failed")

    async def _usage(self, account, services, upstream):
        """Fetch current provider usage and publish observations."""
        row = await self._token(account.id, services)
        for replay in range(2):
            status, headers, raw = await self._raw(
                "GET", USAGE_URL, services, headers=self._headers(row, "application/json"),
                limit=upstream.max_bytes)
            if status == 401 and replay == 0:
                row = await self._token(account.id, services, force=True, observed=row["access_token"])
                continue
            if status == 401:
                self._invalidate(account.id)
                raise ProtocolError("provider usage authentication failed")
            if not 200 <= status < 300:
                raise ProtocolError("provider usage request failed")
            payload = self._object(raw)
            rows = usage_windows(payload)
            if not rows:
                raise ProtocolError("provider usage returned no usable windows")
            self._save_usage(account.id, rows, replace=True)
            if services.availability is not None:
                services.availability(rows)
            if services.blocked is not None:
                services.blocked(blocked_until(payload.get("rate_limit_reset_at")))
            if services.health is not None:
                services.health("authenticated")
            return payload
        raise ProtocolError("provider usage authentication failed")

    async def _credits(self, account, services, upstream):
        """Fetch and persist the reset-credit inventory without spending anything."""
        row = await self._token(account.id, services)
        for replay in range(2):
            status, _, raw = await self._raw(
                "GET", RESET_CREDITS_URL, services, headers=self._headers(row, "application/json"),
                limit=upstream.max_bytes)
            if status == 401 and replay == 0:
                row = await self._token(account.id, services, force=True, observed=row["access_token"])
                continue
            if not 200 <= status < 300:
                raise ProtocolError("provider reset-credit inventory request failed")
            payload = self._object(raw)
            credits = payload.get("credits")
            count = payload.get("available_count", 0)
            if not isinstance(credits, list) or type(count) is not int or count < 0:
                raise ProtocolError("provider reset-credit inventory is invalid")
            with self.db:
                self.db.execute("""INSERT INTO codex_private_reset_credits
                    (account_id,fetched_at,available_count,credits) VALUES(?,?,?,?)
                    ON CONFLICT(account_id) DO UPDATE SET fetched_at=excluded.fetched_at,
                    available_count=excluded.available_count,credits=excluded.credits""",
                                (account.id, time.time(), count, dump({"credits": credits})))
            return payload
        raise ProtocolError("provider reset-credit inventory authentication failed")

    def _inventory(self, account_id):
        row = self.db.execute("SELECT fetched_at,available_count,credits FROM codex_private_reset_credits WHERE account_id=?",
                              (account_id,)).fetchone()
        if row is None:
            return None
        try:
            payload = loads(row[2])
        except (ValueError, UnicodeDecodeError):
            return None
        return {"fetched_at": row[0], "available_count": row[1], "credits": payload.get("credits", [])}

    async def _spend(self, account, services, upstream):
        async with self._credit_lock(account.id):
            return await self._spend_locked(account, services, upstream)

    async def _spend_locked(self, account, services, upstream, *, accept=None):
        pending = self.db.execute("""SELECT redeem_request_id FROM codex_private_reset_spends
                                     WHERE account_id=? AND outcome IN ('pending','consumed_unverified')""",
                                  (account.id,)).fetchone()
        if pending is not None:
            raise ValueError("A reset credit spend is already awaiting verification")
        # Revalidate both observations before spending.
        await self._usage(account, services, upstream)
        inventory = await self._credits(account, services, upstream)
        now = time.time()
        if accept is not None and not accept(inventory, now):
            return {"spent": False}
        if not _available_expirations(inventory, now):
            raise ValueError("No reset credit is currently available")
        row = await self._token(account.id, services)
        if accept is not None and not accept(inventory, time.time()):
            return {"spent": False}
        redeem_id = str(uuid.uuid4())
        with self.db:
            self.db.execute("""INSERT INTO codex_private_reset_spends
                (account_id,redeem_request_id,started_at,outcome) VALUES(?,?,?,'pending')""",
                            (account.id, redeem_id, now))
        try:
            status, _, _ = await self._raw(
                "POST", CONSUME_RESET_URL, services, content=dump({"redeem_request_id": redeem_id}).encode(),
                headers=self._headers(row, "application/json"), limit=64 * 1024)
            if not 200 <= status < 300:
                raise ProtocolError("provider reset-credit spend failed")
        except BaseException:
            # The request may have been accepted. Never replay it; retain the pending marker.
            raise
        with self.db:
            self.db.execute("""UPDATE codex_private_reset_spends SET completed_at=?,outcome='consumed'
                               WHERE redeem_request_id=?""", (time.time(), redeem_id))
        try:
            await self._usage(account, services, upstream)
            await self._credits(account, services, upstream)
        except BaseException:
            with self.db:
                self.db.execute("UPDATE codex_private_reset_spends SET outcome='consumed_unverified' WHERE redeem_request_id=?",
                                (redeem_id,))
            raise
        return {"spent": True, "redeem_request_id": redeem_id}

    async def actions(self, upstream, account, services):
        return self._provider_actions(self._inventory(account.id), time.time())

    @staticmethod
    def _provider_actions(inventory, now):
        actions = [ProviderAction(REFRESH_ACTION, "Refresh provider data",
                                  "Fetch current usage and reset credits from Codex without spending a credit.",
                                  refresh=True)]
        if _available_expirations(inventory, now):
            actions.append(ProviderAction(RESET_ACTION, "Apply reset credit",
                                          "Spend one currently available reset credit.", destructive=True))
        return actions

    async def perform_action(self, upstream, account, services, *, name):
        if name == REFRESH_ACTION:
            async with self._credit_lock(account.id):
                await self._usage(account, services, upstream)
                await self._credits(account, services, upstream)
            return {"ok": True}
        if name == RESET_ACTION:
            return await self._spend(account, services, upstream)
        raise ValueError("Unknown provider action")

    def account_checkboxes(self, account):
        if self._stored(account.id) is None:
            return ()
        return (AccountCheckbox(RESET_AUTOMATION, "Enable automatic resets",
                                "Allow Codex to spend eligible reset credits on this account.",
                                self._auto_enabled(account.id)),)

    async def set_account_checkbox(self, account, *, name, checked):
        async with self._credit_lock(account.id):
            if name != RESET_AUTOMATION or self._stored(account.id) is None or type(checked) is not bool:
                raise ValueError("Invalid account preference")
            with self.db:
                self.db.execute("INSERT INTO codex_private_reset_automation VALUES (?,?) "
                                "ON CONFLICT(account_id) DO UPDATE SET enabled=excluded.enabled",
                                (account.id, int(checked)))

    def _payload(self, body, model):
        if not isinstance(body, dict) or not isinstance(model, str) or not model:
            raise ProjectionError("model is required")
        payload = copy.deepcopy(body)
        value = payload.get("input")
        if isinstance(value, str):
            if not value:
                raise ProjectionError("input must not be empty")
            value = [{"role": "user", "content": value}]
        if not isinstance(value, list) or not value:
            raise ProjectionError("input must be a string or nonempty array")
        _promote_system(payload, value)
        for item in value:
            if not isinstance(item, dict):
                continue
            if item.get("role") == "system":
                item["role"] = "developer"
            if isinstance(item.get("content"), list):
                for block in item["content"]:
                    if isinstance(block, dict):
                        block.pop("prompt_cache_breakpoint", None)
        payload.pop("prompt_cache_options", None)
        payload.update({"model": model, "input": value, "stream": True, "tool_choice": "auto"})
        payload.setdefault("instructions", "")
        payload.setdefault("store", False)
        payload.setdefault("parallel_tool_calls", True)
        payload.setdefault("prompt_cache_key", self.session_id)
        payload.setdefault("include", ["reasoning.encrypted_content"])
        try:
            dump(payload)
        except (TypeError, ValueError):
            raise ProjectionError("request cannot be represented by Codex") from None
        return payload

    async def _consume(self, response, limit, publish, services, account_id, first_deadline):
        guard = _LoopGuard()
        events = []
        loop = asyncio.get_running_loop()
        stage, expires = "first byte", first_deadline

        def observe(kind, event):
            nonlocal stage, expires
            if kind == "response.output_text.delta" and isinstance(event.get("delta"), str):
                part = (event.get("item_id"), event.get("output_index"), event.get("content_index"))
                guard.check(part, event["delta"])
            item = event.get("item")
            answering = kind.startswith(("response.output_text.", "response.content_part.",
                                         "response.function_call_arguments.")) or (
                kind.startswith("response.output_item.") and isinstance(item, dict)
                and item.get("type") in ("message", "function_call"))
            if answering:
                stage = "answering idle"
            elif stage == "first byte":
                stage = "thinking idle"
            expires = loop.time() + PROGRESS_TIMEOUT_S
            if kind in ("response.output_text.delta", "response.output_item.added", "response.output_item.done",
                        "response.function_call_arguments.delta", "response.function_call_arguments.done"):
                events.append(event)
            if kind != "codex.rate_limits":
                return True
            rows = stream_windows(event)
            self._save_usage(account_id, rows)
            if services.availability is not None:
                services.availability(rows)
            if services.blocked is not None and stream_blocked_until(event) is not None:
                services.blocked(stream_blocked_until(event))
            return False

        async def read_frame(source):
            async with asyncio.timeout_at(expires):
                return await anext(source)

        def finish(event):
            final = event.get("response")
            if not isinstance(final, dict):
                raise ProtocolError("missing terminal response")
            return _repair_result([*events, event])

        try:
            return await read_stream(response, limit, publish, observe, read_frame=read_frame, finish=finish)
        except TimeoutError:
            raise AttemptFailure("target_failure", f"Codex stream stalled ({stage})", status=504,
                                 client_status=504, retryable=True) from None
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

    async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
        payload = self._payload(body, model)
        if account is None:
            raise self._credential_failure()
        self._require_http(services)
        row = await self._token(account.id, services)
        if services.submitted is not None:
            services.submitted(payload)
        encoded = dump(payload).encode()
        replayed = False
        while True:
            try:
                first_deadline = asyncio.get_running_loop().time() + FIRST_EVENT_TIMEOUT_S
                async with asyncio.timeout_at(first_deadline):
                    response = await services.http.send(httpx.Request(
                        "POST", RESPONSES_URL, content=encoded,
                        headers=self._headers(row, "text/event-stream")), stream=True)
            except TimeoutError:
                raise AttemptFailure("target_failure", "Codex stream stalled (first byte)", status=504,
                                     client_status=504, retryable=True) from None
            try:
                status, headers = response.status_code, response.headers
                if services.received is not None:
                    services.received(status, headers)
                if 200 <= status < 300:
                    rows = header_windows(headers)
                    self._save_usage(account.id, rows)
                    if services.availability is not None:
                        services.availability(rows)
                    if services.blocked is not None and header_blocked_until(headers) is not None:
                        services.blocked(header_blocked_until(headers))
                    if services.health is not None:
                        services.health("authenticated")
                if status == 401 and not replayed:
                    replayed = True
                    await response.aclose()
                    row = await self._token(account.id, services, force=True, observed=row["access_token"])
                    continue
                if not 200 <= status < 300:
                    if status == 429:
                        with self.db:
                            self.db.execute("UPDATE codex_private_usage SET fetched_at=0 WHERE account_id=?",
                                            (account.id,))
                    code = status if 400 <= status < 600 else 502
                    value = None if status in (401, 403, 429) else error_body(
                        await read_body(response, upstream.max_bytes))[0]
                    raise failure(code, headers, value, account)
                media_type = headers.get("content-type", "").strip()
                if media_type and media_type.partition(";")[0].strip().lower() != "text/event-stream":
                    raise ProtocolError("upstream did not return an SSE stream")
                raw, result = await self._consume(
                    response, upstream.max_bytes, publish, services, account.id, first_deadline)
                if services.observed is not None:
                    services.observed(raw)
                return result
            finally:
                await response.aclose()
