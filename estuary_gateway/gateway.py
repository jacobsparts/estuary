import asyncio
import copy
import hmac
import json
import logging
import math
import re
import secrets
import sqlite3
import time
from collections import Counter
from dataclasses import replace
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from email.utils import parsedate_to_datetime

import httpx
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect
from starlette.responses import Response
from starlette.routing import Route

from .credentials import Credentials, digest
from .config import Config, Route as RouteSpec, Target, atomic_save
from .state import Routing, Store
from .transports.registry import TRANSPORTS, build, selectors
from .transports.contract import (AccountCheckbox, AttemptFailure, Interaction, ProjectionError, ProtocolError, ProviderAction,
                                  Services, Transport, Upstream)
from .transports.wire import dump, loads

log = logging.getLogger(__name__)


def valid_model_name(name):
    return 1 <= len(name) <= 256 and bool(name.strip()) and name.isprintable() and name not in {
        "__proto__", "__v_isReactive", "__v_isReadonly", "__v_raw", "__v_skip", "__v_isRef",
    }


def error(message, kind="gateway_error"):
    return {"error": {"type": kind, "message": message}}


def json_response(body, status=200, headers=None):
    return Response(dump(body).encode(), status, headers, media_type="application/json")


async def request_bytes(request, limit):
    buf = bytearray()
    async for chunk in request.stream():
        if len(buf) + len(chunk) > limit:
            raise OverflowError
        buf.extend(chunk)
    return bytes(buf)


def failure_diagnostics(value, credential, proxy):
    """Keep bounded operator diagnostics without persisting authentication fields."""
    secrets_to_hide = [credential.secret] if credential is not None and credential.secret else []
    if proxy:
        password = httpx.URL(proxy).password
        if password:
            secrets_to_hide.append(password)
    sensitive = re.compile(r"(?:^|_)(?:authorization|cookie|password|secret|token|api_key|private_key|apikey)s?$", re.I)

    def redact(text):
        for secret in sorted(set(secrets_to_hide), key=len, reverse=True):
            text = text.replace(secret, "[redacted]")
        return re.sub(r"\bBearer[ \t]+[A-Za-z0-9._~+/=-]+", "Bearer [redacted]", text, flags=re.I)

    def clean(item):
        if isinstance(item, dict):
            return {redact(key): "[redacted]" if sensitive.search(key.replace("-", "_")) else clean(val)
                    for key, val in item.items()}
        if isinstance(item, list):
            return [clean(val) for val in item]
        return redact(item) if isinstance(item, str) else item

    if value is None or value == "":
        return None
    try:
        cleaned = clean(value)
        encoded = dump(cleaned)
    except (ValueError, TypeError, RecursionError):
        return "Upstream diagnostics could not be retained"
    if len(encoded) > 8192:
        return encoded[:4096] + "… [truncated]"
    return cleaned


def invalid_request(status):
    return status in {400, 405, 413, 415, 422}


def reset_epoch(value, now):
    if value is None:
        return None
    try:
        value = float(value)
    except (ValueError, TypeError):
        if isinstance(value, str) and re.fullmatch(r"(?:\d+(?:\.\d+)?(?:ms|[dhms]))+", value):
            units = {"d": 86400, "h": 3600, "m": 60, "s": 1, "ms": 0.001}
            delay = sum(float(n) * units[u] for n, u in re.findall(r"(\d+(?:\.\d+)?)(ms|[dhms])", value))
            return now + delay if math.isfinite(delay) else None
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return dt.timestamp() if dt.tzinfo else None
        except (ValueError, AttributeError, OverflowError):
            return None
    if math.isfinite(value) and value >= 0:
        return value if value >= 1_000_000_000 else now + value
    return None


def retry_delay(headers, now):
    value = headers.get("retry-after")
    try:
        delay = float(value)
    except (ValueError, TypeError):
        try:
            delay = max(0, parsedate_to_datetime(value).timestamp() - now)
        except (ValueError, TypeError, OverflowError):
            return None
    return delay if math.isfinite(delay) and delay >= 0 else None


class Delivery:
    def __init__(self, send, stream, rid):
        self.send = send
        self.stream = stream
        self.rid = str(rid).encode()
        self.started = False
        self.disconnected = False
        self.sequence = 0

    async def start(self, status, media, extra=()):
        self.started = True  # Never switch providers once a send has been attempted.
        await self.send({"type": "http.response.start", "status": status, "headers": [
            (b"content-type", media), (b"x-request-id", self.rid), (b"cache-control", b"no-store"), *extra]})

    async def event(self, kind, body):
        payload = f"event: {kind}\ndata: {dump(body)}\n\n".encode()
        if not self.started:
            await self.start(200, b"text/event-stream", [(b"x-accel-buffering", b"no")])
        seq = body.get("sequence_number")
        if type(seq) is int:
            self.sequence = seq + 1
        await self.send({"type": "http.response.body", "body": payload, "more_body": True})

    async def finish(self, status, body, media=b"application/json", retry_after=None):
        if self.started:
            if status >= 400:
                err = body.get("error", body) if isinstance(body, dict) else {"message": str(body)}
                if not isinstance(err, dict):
                    err = {"message": str(err)}
                await self.event("error", {"type": "error", "sequence_number": self.sequence,
                                           "code": err.get("code"), "param": err.get("param"),
                                           "message": err.get("message", "upstream stream failed")})
            wire = b""
        else:
            extra = [(b"retry-after", retry_after.encode("latin1"))] if retry_after is not None else []
            await self.start(status, media, extra)
            wire = dump(body).encode() if media == b"application/json" else body.encode("utf-8", "replace")
        await self.send({"type": "http.response.body", "body": wire, "more_body": False})


CATALOG_POLL_INTERVAL_S = 12 * 60 * 60


class Gateway:
    def __init__(self, config_path, database, transport=None):
        self.path = config_path
        self.store = Store(database)
        try:
            self.credentials = Credentials(self.store.db)
            self.config = Config(config_path.read_text(encoding="utf-8"),
                                 self.credentials.upstream())
        except BaseException:
            self.store.db.close()
            raise
        self.retention_due = asyncio.Event()
        self.retention_due.set()
        self.quota_polls = {}
        self.routing = Routing(self.store)
        self.changed = asyncio.Event()
        self.waiters = {}
        self.transport = transport
        self.adapters = {}
        self.clients = {}
        self.tasks = []
        self.sync_status = {}
        self.app = Starlette(lifespan=self.lifespan, routes=[
            Route("/v1/models", self.models), Route("/v1/responses", self.responses, methods=["POST"]),
        ])

    def adapter(self, name):
        if name not in self.adapters:
            self.adapters[name] = build(name)
        return self.adapters[name]

    @asynccontextmanager
    async def lifespan(self, app):
        for name in TRANSPORTS:
            adapter = self.adapter(name)
            startup = getattr(adapter, "startup", None)
            if startup is not None:
                await startup(self.store.db)
        for name, adapter in self.adapters.items():
            start = getattr(adapter, "start_background", None)
            if start is not None:
                start(lambda name=name: self.transport_rosters(name))
        self.interactions = {}
        self.interaction_lock = asyncio.Lock()
        self.start_sync()
        maintenance = asyncio.create_task(self.maintain_retention())
        reaper = asyncio.create_task(self.expire_interactions())
        try:
            yield
        finally:
            self.tasks.append(maintenance)
            reaper.cancel()
            await asyncio.gather(reaper, return_exceptions=True)
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)
            for adapter in self.adapters.values():
                shutdown = getattr(adapter, "shutdown", None)
                if shutdown is not None:
                    await shutdown()
            for c in self.clients.values():
                await c.aclose()
            self.store.db.close()

    def notify(self):
        self.changed.set()
        self.changed = asyncio.Event()

    def _managed(self, connection, account_id=None):
        config = self.config
        conn = config.spec.connections.get(connection)
        if conn is None or conn.auth != "managed":
            raise ValueError("Unknown managed connection")
        adapter = self.adapter(conn.transport)
        if not all(hasattr(adapter, name) for name in (
                "enroll", "continue_enrollment", "cancel_enrollment", "inspect", "remove")):
            raise ValueError("Transport does not support managed accounts")
        account = None
        if account_id is not None:
            if not isinstance(account_id, str):
                raise ValueError("Unknown managed account")
            account = self.credentials.managed(connection, account_id)
            if account is None:
                raise ValueError("Unknown managed account")
        return config, conn, adapter, account

    def _reload_roster(self):
        candidate = Config(self.config.text, self.credentials.upstream())
        self.install_config(candidate, restart_sync=True)

    async def _provider(self, operation, *args, **kwargs):
        try:
            return await operation(*args, **kwargs)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Provider exceptions may contain authentication material; never log or return them.
            log.warning("Managed account operation failed")
            raise ValueError("Managed account operation failed") from None

    async def _cancel_interaction(self, interaction_id):
        item = self.interactions.pop(interaction_id, None)
        if item is None:
            return
        try:
            config, conn, adapter, account = self._managed(item["connection"], item["account_id"])
            upstream, services = self.upstream_services(config, item["connection"], account)
            await self._provider(adapter.cancel_enrollment, upstream, account, services,
                                 interaction_id=interaction_id)
        except ValueError:
            pass

    @staticmethod
    def _safe_details(value):
        forbidden = {"secret", "password", "token", "access_token", "refresh_token", "api_key",
                     "authorization", "cookie", "private_key"}
        def clean(item):
            if item is None or type(item) in (str, int, float, bool):
                if isinstance(item, str) and (len(item) > 4096 or not item.isprintable()):
                    raise ValueError("Transport returned invalid account details")
                return item
            if isinstance(item, (list, tuple)):
                return [clean(row) for row in item][:256]
            if isinstance(item, dict):
                result = {}
                for key, row in tuple(item.items())[:256]:
                    if (not isinstance(key, str) or not key or len(key) > 128 or not key.isprintable()
                            or key.casefold() in forbidden or key.casefold().endswith(("_secret", "_token", "_password"))):
                        raise ValueError("Transport returned unsafe account details")
                    result[key] = clean(row)
                return result
            raise ValueError("Transport returned invalid account details")
        return clean(value)

    @staticmethod
    def _interaction(value):
        if not isinstance(value, Interaction):
            raise ValueError("Transport returned an invalid interaction")
        if (value.kind not in {"text", "link", "code", "input", "wait"} or not isinstance(value.message, str)
                or not 1 <= len(value.message) <= 4096 or not value.message.isprintable()
                or not isinstance(value.ttl_s, (int, float)) or not 1 <= value.ttl_s <= 900):
            raise ValueError("Transport returned an invalid interaction")
        public = {"kind": value.kind, "message": value.message}
        if value.kind == "link":
            try:
                url = httpx.URL(value.url)
            except (httpx.InvalidURL, TypeError, ValueError):
                raise ValueError("Transport returned an invalid interaction") from None
            if (url.scheme not in {"http", "https"} or not url.host or url.userinfo
                    or len(value.url) > 4096 or not value.url.isprintable()):
                raise ValueError("Transport returned an invalid interaction")
            public["url"] = value.url
        if value.kind == "code":
            if not isinstance(value.code, str) or not 1 <= len(value.code) <= 256 or not value.code.isprintable():
                raise ValueError("Transport returned an invalid interaction")
            public["code"] = value.code
        if value.kind == "input":
            if value.label is not None and (not isinstance(value.label, str) or not 1 <= len(value.label) <= 128
                                             or not value.label.isprintable()):
                raise ValueError("Transport returned an invalid interaction")
            public["label"] = value.label or "Response"
        return public, float(value.ttl_s)

    def account_checkboxes(self, adapter, account):
        describe = getattr(adapter, "account_checkboxes", None)
        if not account.managed or describe is None or not hasattr(adapter, "set_account_checkbox"):
            return []
        return [{"name": item.name, "label": item.label, "description": item.description, "checked": item.checked}
                for item in describe(account) if isinstance(item, AccountCheckbox)
                and type(item.checked) is bool
                and all(isinstance(text, str) and 0 < len(text) <= 1024 and text.isprintable()
                        for text in (item.name, item.label, item.description))]

    async def managed_account(self, session, data):
        """Run one operator-managed account operation without retaining provider values."""
        if not isinstance(session, bytes):
            raise ValueError("Operator login required")
        action = data.get("action")
        connection = data.get("connection")
        if action not in {"enroll", "reconnect", "continue", "cancel", "inspect", "enable", "disable", "remove", "set_checkbox"} or (
                action not in {"continue", "cancel"} and not isinstance(connection, str)):
            raise ValueError("Invalid managed account action")
        async with self.interaction_lock:
            now = time.time()
            for key, item in tuple(self.interactions.items()):
                if item["expires"] <= now:
                    await self._cancel_interaction(key)
            if action in {"enroll", "reconnect"}:
                config, conn, adapter, account = self._managed(connection, data.get("id"))
                proxy = data.get("proxy")
                if proxy is not None and (not isinstance(proxy, str) or proxy not in config.spec.proxies):
                    raise ValueError("Select a saved proxy or Direct for the managed account")
                if action == "enroll":
                    label = data.get("label")
                    if not isinstance(label, str) or not 1 <= len(label.strip()) <= 128 or not label.isprintable():
                        raise ValueError("Use a nonempty label of at most 128 characters")
                    account = self.credentials.create_managed(connection, label.strip(), proxy)
                    self._reload_roster()
                    config, conn, adapter, account = self._managed(connection, account.id)
                elif "proxy" in data:
                    if not self.credentials.set_managed_proxy(connection, account.id, proxy):
                        raise ValueError("Unknown managed account")
                    self._reload_roster()
                    config, conn, adapter, account = self._managed(connection, account.id)
                if any(item["account_id"] == account.id for item in self.interactions.values()):
                    raise ValueError("An enrollment is already active for this account")
                interaction_id = secrets.token_urlsafe(24)
                upstream, services = self.upstream_services(config, connection, account)
                try:
                    step = await self._provider(adapter.enroll, upstream, account, services,
                                                interaction_id=interaction_id, reconnect=action == "reconnect")
                    public, ttl = self._interaction(step)
                except BaseException:
                    if action == "enroll":
                        # Best-effort provider cleanup before removing the generic roster entry.
                        with suppress(ValueError):
                            await self._provider(adapter.cancel_enrollment, upstream, account, services,
                                                 interaction_id=interaction_id)
                        self.credentials.delete_managed(connection, account.id)
                        self._reload_roster()
                    raise
                self.interactions[interaction_id] = {"connection": connection, "account_id": account.id,
                                                     "session": session, "expires": now + ttl,
                                                     "reconnect": action == "reconnect"}
                return {"id": account.id, "interaction_id": interaction_id, "interaction": public}
            if action in {"continue", "cancel"}:
                interaction_id = data.get("interaction_id")
                item = self.interactions.get(interaction_id) if isinstance(interaction_id, str) else None
                if item is None or not hmac.compare_digest(item["session"], session):
                    raise ValueError("Enrollment expired or belongs to another session")
                config, conn, adapter, account = self._managed(item["connection"], item["account_id"])
                upstream, services = self.upstream_services(config, item["connection"], account)
                if action == "cancel":
                    await self._cancel_interaction(interaction_id)
                    return {"ok": True}
                value = data.get("value")
                if value is not None and (not isinstance(value, str) or len(value) > 4096 or not value.isprintable()):
                    raise ValueError("Invalid enrollment response")
                step = await self._provider(adapter.continue_enrollment, upstream, account, services,
                                            interaction_id=interaction_id, value=value)
                if step is None:
                    self.interactions.pop(interaction_id, None)
                    # Reauthentication proves the account is usable again.
                    self.store.recover_provider(account.id, time.time())
                    self.notify()
                    if not item["reconnect"]:
                        self.credentials.set_managed_enabled(item["connection"], account.id, True)
                        self._reload_roster()
                    return {"ok": True, "enabled": self.credentials.managed(item["connection"], account.id).enabled}
                public, ttl = self._interaction(step)
                item["expires"] = now + ttl
                return {"interaction_id": interaction_id, "interaction": public}
            config, conn, adapter, account = self._managed(connection, data.get("id"))
            if action == "set_checkbox":
                name, checked = data.get("name"), data.get("checked")
                if account is None or not isinstance(name, str) or type(checked) is not bool or not any(
                        item["name"] == name for item in self.account_checkboxes(adapter, account)):
                    raise ValueError("Invalid managed account setting")
                async with asyncio.timeout(30):
                    await self._provider(adapter.set_account_checkbox, account, name=name, checked=checked)
                return {"ok": True}
            if action == "inspect":
                upstream, services = self.upstream_services(config, connection, account)
                result = await self._provider(adapter.inspect, upstream, account, services)
                if not isinstance(result, dict):
                    raise ValueError("Transport returned invalid account details")
                response = {"id": account.id, "details": self._safe_details(result)}
                list_actions = getattr(adapter, "actions", None)
                if list_actions is not None:
                    actions = await self._provider(list_actions, upstream, account, services)
                    response["actions"] = self._public_actions(actions)
                return response
            if action == "remove":
                upstream, services = self.upstream_services(config, connection, account)
                for interaction_id, item in tuple(self.interactions.items()):
                    if item["account_id"] == account.id:
                        await self._cancel_interaction(interaction_id)
                await self._provider(adapter.remove, upstream, account, services)
                self.store.forget_availability(account.id)
                self.credentials.delete_managed(connection, account.id)
                self._reload_roster()
                return {"ok": True}
            enabled = action == "enable"
            if not self.credentials.set_managed_enabled(connection, account.id, enabled):
                raise ValueError("Unknown managed account")
            self._reload_roster()
            return {"ok": True, "enabled": enabled}

    @staticmethod
    def _public_actions(actions):
        if not isinstance(actions, (list, tuple)) or not all(
                isinstance(item, ProviderAction) and all(
                    isinstance(text, str) and 0 < len(text) <= 1024 and text.isprintable()
                    for text in (item.name, item.label, item.description))
                and type(item.destructive) is bool and type(item.refresh) is bool for item in actions):
            raise ValueError("Transport returned invalid provider actions")
        return [dict(name=item.name, label=item.label, description=item.description,
                     destructive=item.destructive, refresh=item.refresh) for item in actions]

    def cached_provider(self, adapter, account):
        cached = getattr(adapter, "cached_provider", None)
        if cached is None or not account.managed:
            return None
        try:
            snapshot = cached(account)
            if snapshot is not None:
                details, actions = snapshot
                if not isinstance(details, dict):
                    raise ValueError("Transport returned invalid account details")
                return {"details": self._safe_details(details), "actions": self._public_actions(actions)}
        except Exception:
            log.warning("Cached provider details unavailable")
        return None

    async def provider_action(self, session, data):
        """List or run one transport-defined action for an authenticated operator."""
        if not isinstance(session, bytes):
            raise ValueError("Operator login required")
        connection, account_id, operation, name = (data.get(key) for key in ("connection", "id", "operation", "name"))
        if not all(isinstance(value, str) for value in (connection, account_id, operation)):
            raise ValueError("Invalid provider action")
        config, conn, adapter, account = self._managed(connection, account_id)
        list_actions = getattr(adapter, "actions", None)
        perform = getattr(adapter, "perform_action", None)
        if list_actions is None or perform is None:
            raise ValueError("Transport does not support provider actions")
        upstream, services = self.upstream_services(config, connection, account)
        if operation == "list":
            actions = await self._provider(list_actions, upstream, account, services)
            return {"actions": self._public_actions(actions)}
        if operation != "run" or not isinstance(name, str):
            raise ValueError("Invalid provider action")
        available = await self._provider(list_actions, upstream, account, services)
        if not any(isinstance(item, ProviderAction) and item.name == name for item in available):
            raise ValueError("Unknown provider action")
        async with asyncio.timeout(30):
            result = await self._provider(perform, upstream, account, services, name=name)
        if not isinstance(result, dict):
            raise ValueError("Transport returned an invalid provider action result")
        return {"ok": True, "result": self._safe_details(result)}

    async def expire_interactions(self):
        while True:
            await asyncio.sleep(1)
            async with self.interaction_lock:
                now = time.time()
                for interaction_id, item in tuple(self.interactions.items()):
                    if item["expires"] <= now:
                        await self._cancel_interaction(interaction_id)

    async def cancel_managed_session(self, session):
        if not isinstance(session, bytes):
            return
        async with self.interaction_lock:
            for interaction_id, item in tuple(self.interactions.items()):
                if hmac.compare_digest(item["session"], session):
                    await self._cancel_interaction(interaction_id)

    async def maintain_retention(self):
        while True:
            await self.retention_due.wait()
            self.retention_due.clear()
            try:
                self.store.evict(self.config.spec.retain_requests, min(self.quota_polls.values(), default=None))
            except sqlite3.Error:
                log.exception("Log retention failed; retrying")
                await asyncio.sleep(1)
                self.retention_due.set()
            else:
                self.notify()

    def finish_request(self, *args):
        self.store.finish(*args)
        self.retention_due.set()

    def prune_removed_targets(self, current):
        connections, routes = current.get("connections"), current.get("routes")
        if not isinstance(connections, dict) or not isinstance(routes, dict):
            return False
        removed = set()
        for name, conn in self.config.spec.connections.items():
            if name not in connections:
                removed.update((name, model) for model in conn.models)
            elif isinstance(connections[name], dict) and isinstance(models := connections[name].get("models"), dict):
                removed.update((name, model) for model in conn.models.keys() - models.keys())
        if not removed:
            return False
        changed = False
        for name, route in list(routes.items()):
            if not isinstance(route, dict) or not isinstance(targets := route.get("targets"), list):
                continue
            kept = [t for t in targets if not (isinstance(t, dict)
                    and isinstance(t.get("connection"), str) and isinstance(t.get("model"), str)
                    and (t["connection"], t["model"]) in removed)]
            if len(kept) != len(targets):
                changed = True
                if kept:
                    route["targets"] = kept
                else:
                    del routes[name]
        return changed

    def apply(self, text=None, *, restart_sync=True):
        write = text is not None
        if not write:
            text = self.path.read_text(encoding="utf-8")
        current = loads(text)
        if isinstance(current, dict) and self.prune_removed_targets(current):
            text = json.dumps(current, indent=2) + "\n"
            write = True
        self.save_section(text, {}, write=write, restart_sync=restart_sync)

    def ensure_route(self, name):
        config = self.config
        if name in config.spec.routes:
            return config
        if not valid_model_name(name):
            return config
        ordered = sorted(config.spec.connections.items(), key=lambda item: item[1].sort_order)
        targets = [{"connection": conn, "model": name} for conn, spec in ordered if name in spec.models]
        if not targets:
            return config
        if self.path.read_text(encoding="utf-8") != config.text:
            raise ValueError("Configuration file has unapplied edits")
        current = loads(config.text)
        current["routes"][name] = {"strategy": "priority", "targets": targets}
        self.apply(json.dumps(current, indent=2) + "\n", restart_sync=False)
        return self.config

    def save_section(self, text, changes, *, write=True, restart_sync=True):
        spec = Config(text).spec
        for name, rows in self.credentials.upstream("managed").items():
            if not rows:
                continue
            conn = spec.connections.get(name)
            current = self.config.spec.connections.get(name)
            if conn is None:
                raise ValueError("Remove managed accounts before deleting their connection")
            if conn.auth != "managed" or current is None or conn.transport != current.transport:
                raise ValueError("Remove managed accounts before changing their connection")
        stored = {name: tuple(rows) for name, rows in self.credentials.upstream().items()}
        managed = dict(stored)
        for name, rows in changes.items():
            conn = spec.connections.get(name)
            if conn is None:
                raise ValueError("Unknown connection for credentials")
            parsed = self.credentials.parse_pool(rows, managed.get(name, ()), conn)
            if parsed and conn.auth == "none":
                raise ValueError("Credentials require authentication")
            managed[name] = parsed
        removed = set(managed) - spec.connections.keys()
        for name in removed:
            del managed[name]
        for name, rows in managed.items():
            models = spec.connections[name].models
            managed[name] = [replace(
                row,
                model_quotas={model: quota for model, quota in row.model_quotas.items() if model in models},
                model_rolling_limits={model: limits for model, limits in row.model_rolling_limits.items()
                                      if model in models}) for row in rows]
        candidate = Config(text, managed)
        replaced = False
        try:
            with self.store.db:
                for name in removed:
                    self.credentials.save_pool(name, ())
                    self.credentials.save_roster(name, ())
                for name, rows in candidate.credentials.items():
                    self.credentials.save_pool(name, rows if spec.connections[name].auth == "api_key" else ())
                    self.credentials.save_roster(name, rows if spec.connections[name].auth == "managed" else ())
                if write:
                    atomic_save(self.path, text)
                    replaced = True
        except (OSError, sqlite3.Error):
            if replaced:
                atomic_save(self.path, self.config.text)
            raise
        self.install_config(candidate, restart_sync=restart_sync)

    def install_config(self, candidate, *, restart_sync=True):
        old = self.config
        keep = {name: models for name, models in self.routing.catalogs.items()
                if name in candidate.spec.connections
                and candidate.spec.connections[name].catalog_polling
                and candidate.upstream_identity(name) == old.upstream_identity(name)}
        self.config = candidate
        self.routing.catalogs = keep
        rolling_limits = {(row.id, scope): max(limit.window_s for limit in limits)
                          for rows in candidate.credentials.values() for row in rows
                          for scope, limits in (("", row.rolling_limits), *row.model_rolling_limits.items())
                          if limits}
        self.store.extend_rolling(rolling_limits)
        if restart_sync:
            self.start_sync()
        self.retention_due.set()
        self.notify()

    def catalogs_for(self, config, route, initial_catalogs):
        live = self.config
        if config is live:
            return self.routing.catalogs
        catalogs = {}
        for name in {t.connection for t in route.targets}:
            if not config.spec.connections[name].catalog_polling:
                continue
            current = live.spec.connections.get(name)
            source = (self.routing.catalogs if current and current.catalog_polling
                      and config.upstream_identity(name) == live.upstream_identity(name) else initial_catalogs)
            if name in source:
                catalogs[name] = source[name]
        return catalogs

    def client(self, config, credential):
        proxy = config.proxy_url(credential)
        if proxy not in self.clients:
            client = httpx.AsyncClient(transport=self.transport, proxy=proxy if self.transport is None else None,
                                       trust_env=False, timeout=None, follow_redirects=False,
                                       limits=httpx.Limits(max_connections=None, max_keepalive_connections=20))
            # Requests are built without client cookies; do not retain provider cookies either.
            client.cookies.extract_cookies = lambda response: None
            self.clients[proxy] = client
        return self.clients[proxy]

    def upstream_services(self, config, connection, credential):
        c = config.spec.connections[connection]
        if c.auth != "none" and credential is None:
            raise ProtocolError("No upstream credential configured")
        account_id = credential.id if credential is not None else None
        return Upstream(c.base_url or "", config.spec.max_upstream_bytes), Services(
            self.client(config, credential if c.auth != "none" else None),
            availability=self.availability_sink(account_id), health=self.health_sink(account_id),
            blocked=self.blocked_sink(account_id))

    def transport_rosters(self, transport):
        config = self.config
        return {
            name: tuple((account, *self.upstream_services(config, name, account))
                        for account in config.pool(name))
            for name, connection in config.spec.connections.items() if connection.transport == transport
        }

    async def fetch_catalog(self, config, name):
        adapter = self.adapter(config.spec.connections[name].transport)
        catalog = getattr(adapter, "catalog", None)
        if catalog is None:
            raise ProtocolError("transport does not provide a catalog")
        upstream, services = self.upstream_services(config, name, next(iter(config.pool(name)), None))
        async with asyncio.timeout(10):
            return await catalog(upstream, next(iter(config.pool(name)), None), services)

    def catalog_additions(self, config, name, catalog):
        models = config.spec.connections[name].models
        return {model: {"catalog_managed": True,
                        **{f"{key}_limit": value for key, value in catalog[model].items()}}
                for model in sorted(catalog.keys() - models.keys()) if valid_model_name(model)}

    def reconcile_catalog(self, config, name, catalog):
        models = config.spec.connections[name].models
        added = self.catalog_additions(config, name, catalog)
        removed = {model for model, spec in models.items() if spec.catalog_managed and model not in catalog}
        if not (added or removed):
            return
        if self.path.read_text(encoding="utf-8") != config.text:
            raise ValueError("Configuration file has unapplied edits")
        current = loads(config.text)
        configured = current["connections"][name]["models"]
        for model in removed:
            del configured[model]
        configured.update(added)
        self.apply(json.dumps(current, indent=2) + "\n", restart_sync=False)

    def start_sync(self):
        self.tasks = [task for task in self.tasks if not task.done()]
        for task in self.tasks:
            task.cancel()
        config = self.config
        self.sync_status.clear()
        for name, c in config.spec.connections.items():
            if c.catalog_polling:
                self.tasks.append(asyncio.create_task(self.poll(name, "catalog", CATALOG_POLL_INTERVAL_S)))
            if c.quota_sync and c.quota_sync.enabled:
                for credential in config.pool(name):
                    self.tasks.append(asyncio.create_task(self.poll(name, "quota", c.quota_sync.interval_s, credential.id)))

    async def poll(self, name, kind, interval, credential_id=None):
        key = (name, kind) if credential_id is None else (name, kind, credential_id)
        while True:
            config = self.config
            try:
                if kind == "catalog":
                    catalog = await self.fetch_catalog(config, name)
                    if self.config is config:
                        self.reconcile_catalog(config, name, catalog)
                        config = self.config
                        self.routing.catalogs[name] = set(catalog)
                else:
                    credential = next((row for row in config.pool(name) if row.id == credential_id), None)
                    if credential is None:
                        return
                    await self.poll_quota(config, name, credential)
                if self.config is config:
                    self.sync_status[key] = {"ok": True, "at": time.time()}
                    self.notify()
            except (httpx.HTTPError, TimeoutError, ValueError, KeyError, AttributeError, TypeError,
                    OverflowError, OSError, sqlite3.Error):
                if self.config is config:
                    self.sync_status[key] = {"ok": False, "at": time.time()}
            await asyncio.sleep(interval)

    async def poll_quota(self, config, name, credential):
        c = config.spec.connections[name]
        observed = time.time()
        task = asyncio.current_task()
        self.quota_polls[task] = observed
        try:
            adapter = self.adapter(c.transport)
            quota = getattr(adapter, "quota", None)
            if quota is None:
                raise ProtocolError("transport does not provide quota")
            upstream, services = self.upstream_services(config, name, credential)
            async with asyncio.timeout(10):
                rows = await quota(upstream, credential, services, c.quota_sync.path)
            if self.config is not config:
                return
            updates = {}
            charges = {}
            for row in rows:
                model = row.get("model", "")
                if (not isinstance(model, str) or row.get("unit", "requests") != "requests"
                        or (model and model not in c.models)):
                    continue
                if (credential.model_quotas.get(model) if model else credential.quota) is None:
                    continue
                bucket = row.get("bucket_id", "")
                if (not isinstance(bucket, str) or len(bucket) > 256 or
                        (not bucket and "bucket_id" in row) or (model, bucket) in updates):
                    raise ProtocolError("invalid or duplicate quota bucket ID")
                bucket.encode("utf-8")
                n = row.get("remaining")
                reset = reset_epoch(row.get("reset_at"), observed)
                if type(n) is not int or not 0 <= n < 2**63 or (row.get("reset_at") is not None and reset is None):
                    raise ProtocolError("invalid provider quota signal")
                if model not in charges:
                    charges[model] = self.store.charged_since(credential.id, model, observed)
                updates[model, bucket] = max(0, n - charges[model]), reset
            self.store.update_caps(credential.id, "endpoint", updates, observed)
        finally:
            del self.quota_polls[task]
            self.retention_due.set()

    def authorized(self, request):
        auth = request.headers.get("authorization", "").split(" ", 1)
        return (len(auth) == 2 and auth[0].lower() == "bearer"
                and self.credentials.valid_client(digest(auth[1])))

    async def models(self, request):
        config = self.config
        if not self.authorized(request):
            return json_response(error("Invalid API key", "authentication_error"), 401,
                                 {"www-authenticate": "Bearer"})
        data = []
        for name, route in config.spec.routes.items():
            entry = {"id": name, "object": "model", "created": 0, "owned_by": "gateway"}
            targets = [config.spec.connections[t.connection].models[t.model] for t in route.targets]
            limits = {}
            for key in ("context", "input", "output"):
                values = [getattr(model, f"{key}_limit") for model in targets]
                if all(value is not None for value in values):
                    limits[key] = min(values)
            if limits:
                entry["limit"] = limits
            data.append(entry)
        return json_response({"object": "list", "data": data})

    async def responses(self, request):
        config = self.config
        status, problem, body = 0, None, None
        if not self.authorized(request):
            status, problem = 401, error("Invalid API key", "authentication_error")
        else:
            raw = None
            try:
                raw = await request_bytes(request, config.spec.max_request_bytes)
                body = loads(raw)
            except OverflowError:
                status, problem = 413, error("Request body too large", "invalid_request_error")
            except ClientDisconnect:
                status, problem = 499, error("Client disconnected")
            except (ValueError, RecursionError):
                body = {"invalid_json": raw.decode("utf-8", "replace")} if raw is not None else None
                status, problem = 400, error("Invalid JSON", "invalid_request_error")
        name = body.get("model") if isinstance(body, dict) else None
        name = name if isinstance(name, str) else None
        if not status:
            if not name or not isinstance(body.get("input"), (str, list)) or type(body.get("stream", False)) is not bool:
                status, problem = 400, error("model, input and boolean stream are required or must be valid", "invalid_request_error")
            elif (body.get("previous_response_id") is not None or body.get("conversation") is not None
                  or body.get("background") not in (None, False)):
                status, problem = 400, error("Only stateless foreground requests are supported", "invalid_request_error")
            else:
                config = self.config
                route = config.spec.routes.get(name)
                if route is None:
                    connection, separator, model = name.partition("/")
                    provider = config.spec.connections.get(connection) if separator else None
                    if provider is not None:
                        if model in provider.models:
                            route = RouteSpec(targets=[Target(connection=connection, model=model)])
                        else:
                            status, problem = 404, error("Model not configured on the specified connection",
                                                         "invalid_request_error")
                    else:
                        try:
                            if config.spec.on_demand_routes:
                                config = self.ensure_route(name)
                            route = config.spec.routes.get(name)
                        except (ValueError, OSError, sqlite3.Error):
                            log.exception("Could not save an on-demand route")
                            status, problem = 503, error("Could not save an on-demand route")
                        else:
                            if route is None:
                                status, problem = 404, error("Unknown route", "invalid_request_error")
        log_name = name.encode("utf-8", "backslashreplace").decode("utf-8") if name is not None else None
        rid = self.store.request(log_name, body)
        if status:
            outcome = {401: "unauthorized", 499: "cancelled"}.get(status, "rejected")
            self.finish_request(rid, status, problem, [], None, outcome)
            return json_response(problem, status, {"x-request-id": str(rid), **({"www-authenticate": "Bearer"} if status == 401 else {})})

        initial_catalogs = self.routing.catalogs.copy()

        async def deliver(scope, receive, send):
            delivery = Delivery(send, body.get("stream", False), rid)
            job = asyncio.create_task(self.infer(config, rid, route, body, delivery, initial_catalogs))

            async def watch():
                while (await receive())["type"] != "http.disconnect":
                    pass
                delivery.disconnected = True
                if not job.done() and not job.cancelling():
                    job.cancel()

            watcher = asyncio.create_task(watch())
            try:
                await asyncio.wait((job, watcher), return_when=asyncio.FIRST_COMPLETED)
                if watcher.done() and not watcher.cancelled():
                    watcher.result()
                with suppress(asyncio.CancelledError, OSError):
                    await job
            finally:
                watcher.cancel()
                if not job.done() and not job.cancelling():
                    job.cancel()
                await asyncio.gather(job, watcher, return_exceptions=True)

        return deliver

    def older_waiter_connections(self, rid):
        # Only hold a connection for an older waiter that can actually use it now.
        held = set()
        for older in sorted(self.waiters):
            if older >= rid:
                break
            connection = self.waiters[older](held)
            if connection is not None:
                held.add(connection)
        return held

    async def infer(self, config, rid, route, body, delivery, initial_catalogs):
        spec = config.spec
        loop = asyncio.get_running_loop()
        deadline = loop.time() + route.route_timeout_s
        decisions = []
        count = Counter()
        exhausted = set()
        route_pass = 1
        attempted_this_pass = False
        target_attempt = 0
        prefer_retry = None
        selected = None
        last = None
        status, result, outcome = 503, error("No eligible upstream target"), "unavailable"
        media, retry = b"application/json", None

        def candidates(remaining):
            catalogs = self.catalogs_for(config, route, initial_catalogs)
            return self.routing.candidates(config, route, remaining, exhausted, catalogs)

        def choose(ready):
            retry_row = next((r for r in ready if (r["connection"], r["model"]) == prefer_retry), None)
            if retry_row is not None:
                return retry_row, "retry"
            return (max(ready, key=lambda r: r["score"]) if route.strategy == "auto" else ready[0]), route.strategy

        def waiting_connection(held):
            if delivery.disconnected:
                return None
            ready = [r for r in candidates(deadline - loop.time()) if not r["skip"] and r["connection"] not in held]
            return choose(ready)[0]["connection"] if ready else None

        def leave_queue():
            if self.waiters.pop(rid, None) is not None:
                self.notify()

        try:
            # Let the disconnect listener observe an already queued disconnect first.
            await asyncio.sleep(0)
            while True:
                if delivery.disconnected:
                    raise asyncio.CancelledError
                remaining = deadline - loop.time()
                rows = candidates(remaining)
                held = self.older_waiter_connections(rid)
                for row in rows:
                    if not row["skip"] and row["connection"] in held:
                        row["skip"].append("older_request")
                if not decisions or decisions[-1].get("candidates") != rows:
                    decisions.append({"remaining_s": max(0, remaining), "pass": route_pass, "candidates": rows})
                if prefer_retry is not None:
                    retry_row = next(r for r in rows if (r["connection"], r["model"]) == prefer_retry)
                    if retry_row["skip"]:
                        cooldown = self.routing.retry_at(config, prefer_retry) - time.time()
                        if ("throttled" in retry_row["skip"] and
                                set(retry_row["skip"]) <= {"throttled", "capacity", "quota_reserved"} and
                                max(0, cooldown) + route.target_timeout_s <= deadline - loop.time()):
                            leave_queue()
                            if cooldown > 0:
                                try:
                                    async with asyncio.timeout(cooldown):
                                        await self.changed.wait()
                                except TimeoutError:
                                    pass
                            # Recheck cooldown, eligibility and budget before retrying.
                            await asyncio.sleep(0)
                            continue
                        exhausted.add(prefer_retry)
                        prefer_retry = None
                        continue
                ready = [r for r in rows if not r["skip"]]
                if not ready:
                    waiting = [r for r in rows if set(r["skip"]) <= {"capacity", "quota_reserved", "older_request"}]
                    if waiting:
                        wait = deadline - loop.time() - route.target_timeout_s
                        if wait > 0:
                            self.waiters[rid] = waiting_connection
                            try:
                                async with asyncio.timeout(wait):
                                    await self.changed.wait()
                            except TimeoutError:
                                pass
                            # Give a simultaneous disconnect a chance to latch before admission.
                            await asyncio.sleep(0)
                            continue
                    leave_queue()
                    if attempted_this_pass and route_pass <= route.route_retry:
                        route_pass += 1
                        exhausted.clear()
                        attempted_this_pass = False
                        continue
                    if last:
                        status, result, media, retry = last
                        outcome = "upstream_error"
                    elif count:
                        status, result, outcome = 502, error("Upstream attempts failed"), "upstream_error"
                    elif all("quota" in row["skip"] for row in rows):
                        status, result, outcome = 429, error("Upstream quota exhausted", "rate_limit_error"), "quota"
                    break
                row, selection_reason = choose(ready)
                t = route.targets[row["priority"]-1]
                conn = spec.connections[t.connection]
                adapter = self.adapter(conn.transport)
                if delivery.disconnected:
                    raise asyncio.CancelledError
                attempt_deadline = loop.time() + route.target_timeout_s
                if attempt_deadline > deadline:
                    continue
                selected = list(t.pair)
                target_attempt = target_attempt + 1 if prefer_retry is not None else 1
                count[t.pair] += 1
                attempted_this_pass = True
                decisions.append({"selected": selected, "attempt": count[t.pair],
                                  "pass": route_pass, "reason": selection_reason})
                leave_queue()
                try:
                    outcome, result, failure = await self.dispatch(
                        config, rid, t, adapter, body, delivery, attempt_deadline)
                except ProjectionError as exc:
                    decisions.pop()  # Projection happens inside the attempt, before submission.
                    decisions.append({"selected": selected, "reason": "projection_error"})
                    status, result, outcome = 400, error(str(exc), "invalid_request_error"), "rejected"
                    break
                if outcome in ("success", "incomplete"):
                    status, media, retry = 200, b"application/json", None
                    break
                if failure is not None:
                    last = (failure.client_status, error(str(failure)), b"application/json", None)
                if outcome == "request_error" or delivery.started:
                    status, result, media, retry = last or (
                        502, error("Upstream stream failed"), b"application/json", None)
                    break
                if target_attempt <= route.target_retry and (outcome == "timeout"
                        or (failure is not None and failure.retryable)):
                    prefer_retry = t.pair
                else:
                    exhausted.add(t.pair)
                    prefer_retry = None
                # Allow an already queued disconnect to cancel before the next admission.
                await asyncio.sleep(0)
            if delivery.disconnected:
                raise asyncio.CancelledError
            await delivery.finish(status, result, media, retry)
        except (asyncio.CancelledError, OSError):
            status, result, outcome = 499, None, "cancelled"
            raise
        except Exception:
            log.exception("Unexpected inference error (request %s)", rid)
            status, result, outcome = 500, error("Internal gateway error"), "internal_error"
            await delivery.finish(status, result)
        finally:
            leave_queue()
            self.finish_request(rid, status, result, decisions, selected, outcome)

    def availability_sink(self, credential_id):
        def observe(rows):
            if credential_id is not None:
                self.store.observe_availability(credential_id, rows, time.time())
                self.notify()
        return observe

    def health_sink(self, credential_id):
        def observe(status):
            if credential_id is not None:
                self.store.observe_health(credential_id, status, time.time())
                self.notify()
        return observe

    def blocked_sink(self, credential_id):
        def observe(blocked_until):
            if credential_id is not None:
                self.store.observe_blocked(credential_id, blocked_until, time.time())
                self.notify()
        return observe

    async def select_credential(self, config, pair, excluded):
        now = time.time()
        eligible = tuple(row for row, until, reason in self.routing.credential_options(config, pair, now, excluded)
                         if until <= now and reason is None)
        if not eligible:
            return None
        conn = config.spec.connections[pair[0]]
        selector = selectors(conn.transport)[conn.credential_selection]
        if isinstance(selector, str):
            choose = getattr(self.adapter(conn.transport), selector)
            entries = tuple((account, *self.upstream_services(config, pair[0], account)) for account in eligible)
            selected = await choose(entries, single=len(config.pool(pair[0])) == 1)
            if selected is None:
                return None
            if not any(row is selected and until <= time.time() and reason is None
                       for row, until, reason in self.routing.credential_options(config, pair, time.time(), excluded)):
                return None
        else:
            selected = selector(eligible, self.routing.last_attempted.get(pair[0]))
        if not any(row is selected for row in eligible):
            raise ValueError("Credential selector returned an ineligible account")
        return selected

    async def dispatch(self, config, rid, target, adapter, body, delivery, deadline):
        pair = target.pair
        conn = config.spec.connections[pair[0]]
        state = self.routing
        scopes = ((pair[0], ""), pair)
        loop = asyncio.get_running_loop()
        tried = set()
        result = ("failure", None, None)
        # Keep the admitted capacity until this dispatch, including failover, finishes.
        for scope in scopes:
            state.busy[scope] += 1
        try:
            while loop.time() < deadline:
                try:
                    async with asyncio.timeout_at(deadline):
                        credential = await self.select_credential(config, pair, tried) if conn.auth != "none" else None
                except TimeoutError:
                    return "timeout", None, AttemptFailure("target_failure", "Credential selection timed out",
                                                           status=504, client_status=504, retryable=True)
                if conn.auth != "none" and credential is None:
                    break
                if credential is not None:
                    tried.add(credential.id)
                result = await self.attempt(config, rid, target, adapter, body, delivery,
                                            credential=credential, deadline=deadline, tried=tried)
                failure = result[2]
                if (failure is None or failure.kind != "credential_unavailable" or credential is None
                        or delivery.started):
                    break
                await asyncio.sleep(0)
                if delivery.disconnected:
                    raise asyncio.CancelledError
                if self.store.disabled().intersection(scopes):
                    break
            return result
        finally:
            for scope in scopes:
                state.busy[scope] -= 1
            self.notify()

    async def attempt(self, config, rid, target, adapter: Transport, body, delivery, *, credential, deadline, tried):
        spec = config.spec
        pair = target.pair
        scopes = ((pair[0], ""), pair)
        state = self.routing
        credential_id = credential.id if credential is not None else None
        aid = self.store.attempt(rid, target, credential_id)
        start = time.monotonic()
        quota_scopes = ((credential_id, ""), (credential_id, pair[1])) if credential_id is not None else ()
        rolling_scopes = tuple(scope for scope, limits in (
            ("", credential.rolling_limits if credential is not None else ()),
            (pair[1], credential.model_rolling_limits.get(pair[1], []) if credential is not None else ()),
        ) if limits)
        for scope in scopes:
            state.pending[scope] += 1
        for scope in quota_scopes:
            state.credential_pending[scope] += 1
        for scope in rolling_scopes:
            state.rolling_pending[credential_id, scope] += 1
        submitted = logged = False
        raw = projected = failure = status = detail = None
        outcome = "failure"
        connection = config.spec.connections[pair[0]]

        def mark_submitted(payload):
            nonlocal submitted
            if submitted:
                raise ProtocolError("transport submitted more than once")
            charged_at = time.time()
            windows = []
            if credential is not None:
                for model, quota in (("", credential.quota), (pair[1], credential.model_quotas.get(pair[1]))):
                    if quota is not None:
                        window = state.window_start(quota, charged_at)
                        windows.append((model, window, window + quota.window_s))
            rolling_charges = [(scope, charged_at + max(limit.window_s for limit in limits))
                               for scope, limits in (
                ("", credential.rolling_limits if credential is not None else ()),
                (pair[1], credential.model_rolling_limits.get(pair[1], []) if credential is not None else ()),
            ) if limits]
            self.store.submitted(aid, payload, credential_id, pair[1], charged_at, windows, rolling_charges)
            submitted = True
            if credential_id is not None:
                state.last_attempted[pair[0]] = credential_id
            for scope in scopes:
                state.pending[scope] -= 1
            for scope in quota_scopes:
                state.credential_pending[scope] -= 1
            for scope in rolling_scopes:
                state.rolling_pending[credential_id, scope] -= 1

        def received(code, headers):
            nonlocal status
            status = code
            observed = time.time()
            parse = getattr(adapter, "response_quota", None)
            if credential is not None and parse is not None:
                for model, remaining, reset in parse(headers, pair[1], observed):
                    quota = credential.model_quotas.get(model) if model else credential.quota
                    if quota and quota.response_headers:
                        self.store.cap(credential_id, model, "headers", remaining, reset, observed)
            self.notify()

        def observed(value):
            nonlocal raw
            raw = value

        upstream, selected_services = self.upstream_services(
            config, pair[0], credential if connection.auth != "none" else None)
        services = Services(selected_services.http, mark_submitted, received, observed,
                            self.availability_sink(credential_id), self.health_sink(credential_id),
                            self.blocked_sink(credential_id))
        try:
            async with asyncio.timeout_at(deadline):
                projected = await adapter.infer(
                    copy.deepcopy(body), pair[1], upstream,
                    credential if connection.auth != "none" else None,
                    delivery.stream or connection.force_stream, deadline, delivery.event if delivery.stream else None, services)
                outcome = "incomplete" if projected.get("status") == "incomplete" else "success"
        except ProjectionError:
            outcome = "rejected"
            if not submitted:
                self.store.discard_attempt(aid)
                logged = True
            raise
        except TimeoutError:
            raw = projected = None
            outcome, detail = "timeout", "attempt deadline exceeded"
            failure = AttemptFailure("target_failure", "Upstream request timed out", status=504,
                                     client_status=504, retryable=True)
        except AttemptFailure as exc:
            if exc.diagnostics is not None:
                raw = failure_diagnostics(exc.diagnostics, credential, config.proxy_url(credential))
            # Keep the classified status for routing, even if HTTP returned 200 before an SSE error.
            status, detail = exc.status, str(exc)
            failure = exc
            outcome = "request_error" if exc.kind == "rejection" else "failure"
            if exc.kind == "credential_unavailable" and credential_id is not None:
                state.failure(credential_id, spec, exc.cooldown, credential=True)
            elif exc.kind == "target_failure":
                state.failure(pair if status is not None else scopes[0], spec, exc.cooldown)
        except (httpx.HTTPError, ProtocolError, ValueError, TypeError, KeyError, AttributeError, RecursionError) as exc:
            detail = str(exc) if isinstance(exc, ProtocolError) else type(exc).__name__
            failure = AttemptFailure("target_failure", "Upstream request failed", diagnostics=str(exc),
                                     retryable=True)
        except (asyncio.CancelledError, OSError):
            outcome, detail = "cancelled", "client disconnected or gateway shutting down"
            raise
        finally:
            if not submitted:
                for scope in scopes:
                    state.pending[scope] -= 1
                for scope in quota_scopes:
                    state.credential_pending[scope] -= 1
                for scope in rolling_scopes:
                    state.rolling_pending[credential_id, scope] -= 1
            if outcome in ("success", "incomplete"):
                for scope in scopes:
                    # Never clear an active cooldown triggered by another in-flight attempt.
                    if state.throttle.get(scope, (0, 0))[1] <= time.time():
                        state.throttle.pop(scope, None)
                if credential_id is not None and state.credential_throttle.get(credential_id, (0, 0))[1] <= time.time():
                    state.credential_throttle.pop(credential_id, None)
            if not logged:
                self.store.finished_attempt(aid, time.monotonic()-start, outcome, status, raw, projected, detail)
            self.notify()
        return outcome, projected, failure
