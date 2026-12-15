"""Operator console and first-party JSON API, separate from inference."""
import asyncio
import hmac
import json
import re
import secrets
import sqlite3
import time
from importlib.resources import files

import httpx
from starlette.applications import Starlette
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from .config import Target
from .credentials import OperatorSessions, password_hash
from .gateway import failure_diagnostics, json_response, request_bytes
from .transports.registry import TRANSPORTS, build, capabilities, selectors
from .transports.contract import AttemptFailure, Services, Upstream
from .transports.wire import dump, loads


ASSETS = {
    "index.html": "text/html",
    "app.js": "text/javascript",
    "app.css": "text/css",
    "logo.svg": "image/svg+xml",
    "favicon.svg": "image/svg+xml",
    "vue.global.prod.js": "text/javascript",
}
SECURITY_HEADERS = {
    "cache-control": "no-store",
    "x-content-type-options": "nosniff",
    "referrer-policy": "no-referrer",
    "x-frame-options": "DENY",
    "cross-origin-resource-policy": "same-origin",
    "content-security-policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
}


def error(message, status=400, headers=None):
    return json_response({"error": message}, status, headers=headers)


def operator_app(gateway):
    credentials = gateway.credentials
    sessions = OperatorSessions(credentials.db)
    cookie = "estuary_operator"
    assets = files("ui")

    async def shell(request):
        return Response(assets.joinpath("index.html").read_bytes(), media_type=ASSETS["index.html"])

    async def static(request):
        name = request.path_params["name"]
        if name not in ASSETS or name == "index.html":
            return error("Asset not found", 404)
        return Response(assets.joinpath(name).read_bytes(), media_type=ASSETS[name])

    async def values(request, limit):
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            return None, error("Use application/json", 415)
        try:
            data = loads((await request_bytes(request, limit)).decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError
        except OverflowError:
            return None, error("JSON body too large", 413)
        except (ValueError, ClientDisconnect, RecursionError):
            return None, error("Invalid JSON object")
        return data, None

    async def auth(request):
        session_key = request.state.session
        account = credentials.operator()
        if request.method in {"GET", "HEAD"}:
            return json_response({"setup": account is None, "authenticated": bool(session_key)})
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        action = data.get("action")
        if action == "logout":
            if not session_key:
                return error("Operator login required", 401)
            await gateway.cancel_managed_session(session_key)
            sessions.revoke(session_key)
            response = json_response({"ok": True})
            response.delete_cookie(cookie, httponly=True, samesite="strict")
            return response
        if action == "setup":
            if account is not None:
                return error("Operator already configured", 409)
        elif action != "login" or account is None:
            return error("Invalid operator authentication action")
        username, password = data.get("username"), data.get("password")
        if (not isinstance(username, str) or not 1 <= len(username.strip()) <= 128
                or not username.isprintable() or not isinstance(password, str)
                or not 1 <= len(password) <= 256 or any(0xD800 <= ord(c) <= 0xDFFF for c in password)):
            return error("Invalid username or password")
        if action == "setup" and len(password) < 12:
            return error("Use a password of at least 12 characters")
        if sessions.checking or time.monotonic() < sessions.retry_at:
            return error("Try again shortly", 429)
        salt = secrets.token_bytes(16) if action == "setup" else account["salt"]
        sessions.checking = True
        try:
            work = asyncio.create_task(asyncio.to_thread(password_hash, password, salt))
            try:
                hashed = await asyncio.shield(work)
            except asyncio.CancelledError:
                # Keep the memory-intensive operation serialized even if its caller goes away.
                await work
                raise
            if action == "setup":
                if not credentials.enroll(username.strip(), salt, hashed):
                    return error("Operator already configured", 409)
            elif not (hmac.compare_digest(hashed, account["password"]) and username.strip() == account["username"]):
                sessions.retry_at = time.monotonic() + 1
                return error("Invalid username or password", 401)
        finally:
            sessions.checking = False
        token = sessions.issue(previous=session_key)
        response = json_response({"authenticated": True, "setup": False})
        response.set_cookie(cookie, token, max_age=sessions.lifetime, httponly=True, samesite="strict",
                            secure=request.url.scheme == "https" or request.headers.get("origin", "").startswith("https://"))
        return response

    async def keys(request):
        if request.method in {"GET", "HEAD"}:
            return json_response({"clients": credentials.client_inventory()})
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        action, label = data.get("action"), data.get("label")
        if action in ("create_client", "rename_client") and (
                not isinstance(label, str) or not 1 <= len(label.strip()) <= 128 or not label.isprintable()):
            return error("Use a nonempty label of at most 128 characters")
        if action == "create_client":
            key_id, token = credentials.create_client(label.strip())
            return json_response({"id": key_id, "token": token}, 201)
        if action in ("revoke_client", "rename_client"):
            key_id = data.get("id")
            if not isinstance(key_id, str):
                return error("Unknown client key", 404)
            found = (credentials.revoke(key_id) if action == "revoke_client"
                     else credentials.rename_client(key_id, label.strip()))
            return json_response({"ok": True}) if found else error("Unknown client key", 404)
        return error("Invalid key action")

    async def dashboard(request):
        spec = gateway.config.spec
        routing = gateway.routing
        disabled = gateway.store.disabled()
        now = time.time()
        ordered = sorted(spec.connections.items(), key=lambda entry: entry[1].sort_order)
        connection_rank = {name: index for index, (name, _) in enumerate(ordered)}
        connections = []
        for name, conn in ordered:
            scopes = []
            for model in ("", *conn.models):
                pair = name, model
                failures, until = routing.throttle.get(pair, (0, 0))
                scopes.append({
                    "model": model, "disabled": pair in disabled,
                    "connection_disabled": bool(model and (name, "") in disabled),
                    "busy": routing.busy[pair], "pending": routing.pending[pair],
                    "concurrency": conn.models[model].concurrency if model else conn.concurrency,
                    "failures": failures, "throttle_until": until if until > now else None,
                })
            accounts = []
            adapter = gateway.adapter(conn.transport)
            for account in gateway.config.pool(name):
                _, until = routing.credential_throttle.get(account.id, (0, 0))
                accounts.append({"id": account.id, "label": account.label,
                                 "throttle_until": until if until > now else None,
                                 "provider": gateway.cached_provider(adapter, account),
                                 "availability": gateway.store.availability(account.id, now),
                                 "health": gateway.store.health(account.id),
                                 "scopes": [
                                     *({"model": model or None,
                                        "quota": routing.quota(account.id, model, quota, now)}
                                       for model, quota in (("", account.quota), *account.model_quotas.items())
                                       if quota is not None),
                                     *({"model": model or None,
                                        "rolling": routing.rolling(account.id, model, limit, now)}
                                       for model, limits in (("", account.rolling_limits),
                                                             *account.model_rolling_limits.items())
                                       for limit in limits)]})
            catalog = routing.catalogs.get(name)
            connections.append({"name": name, "transport": conn.transport, "scopes": scopes, "credentials": accounts,
                                "catalog_size": len(catalog) if catalog is not None else None})
        return json_response({
            "at": now, "connections": connections,
            "routes": [
                {"name": name, "strategy": route.strategy, "route_timeout_s": route.route_timeout_s,
                 "targets": routing.candidates(gateway.config, route, route.route_timeout_s, set(), routing.catalogs)}
                for name, route in spec.routes.items()
            ],
            "sync": [{"connection": name, "kind": kind, **({"credential_id": account[0]} if account else {}), **value}
                     for (name, kind, *account), value in sorted(
                         gateway.sync_status.items(), key=lambda entry: connection_rank.get(entry[0][0], len(ordered)))],
        })

    async def managed_account(request):
        data, rejected = await values(request, 16384)
        if rejected is not None:
            return rejected
        try:
            return json_response(await gateway.managed_account(request.state.session, data))
        except (ValueError, RecursionError) as exc:
            return error(str(exc))
        except (TimeoutError, sqlite3.Error):
            return error("Managed account operation failed", 503)

    async def provider_action(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        try:
            return json_response(await gateway.provider_action(request.state.session, data))
        except (ValueError, RecursionError) as exc:
            return error(str(exc))
        except (TimeoutError, sqlite3.Error):
            return error("Provider action failed", 503)

    async def action(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        connection, model, mode = (data.get(k, "") for k in ("connection", "model", "action"))
        if not all(isinstance(value, str) for value in (connection, model, mode)):
            return error("Invalid action or target")
        conn = gateway.config.spec.connections.get(connection)
        if conn is None or (model and model not in conn.models) or mode not in ("enable", "disable", "reset"):
            return error("Invalid action or target")
        if mode == "reset":
            gateway.routing.throttle.pop((connection, model), None)
        else:
            gateway.store.toggle(connection, model, mode == "disable")
        gateway.notify()
        return JSONResponse({"ok": True})

    async def create_model_route(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        connection, model = data.get("connection"), data.get("model")
        config = gateway.config
        conn = config.spec.connections.get(connection) if isinstance(connection, str) else None
        if conn is None or not isinstance(model, str) or model not in conn.models:
            return error("Unknown connection model", 404)
        if model not in config.spec.routes:
            try:
                config = gateway.ensure_route(model)
            except ValueError:
                return error("Could not create route. Check for unapplied configuration edits.", 409)
            except (OSError, sqlite3.Error):
                return error("Unable to save route", 503)
            if model not in config.spec.routes:
                return error("Model name is not valid for on-demand routing")
        return json_response(configuration())

    async def import_models(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        config = gateway.config
        name = data.get("connection")
        if not isinstance(name, str) or name not in config.spec.connections:
            return error("Unknown connection")
        try:
            catalog = await gateway.fetch_catalog(config, name)
        except httpx.HTTPStatusError as exc:
            return error(f"Upstream HTTP {exc.response.status_code}", 502)
        except (TimeoutError, httpx.TimeoutException):
            return error("Model discovery timed out", 504)
        except (httpx.HTTPError, ValueError, OverflowError, httpx.InvalidURL):
            return error("Could not fetch the upstream model list", 502)
        if gateway.config is not config:
            return error("Configuration changed during model discovery. Refresh the browser and retry.", 409)
        current = loads(config.text)
        models = current["connections"][name]["models"]
        added = gateway.catalog_additions(config, name, catalog)
        updated = 0
        for model in models.keys() & catalog.keys():
            settings = models[model]
            missing = {f"{key}_limit": value for key, value in catalog[model].items()
                       if settings.get(f"{key}_limit") is None}
            if missing:
                settings.update(missing)
                updated += 1
        if added or updated:
            models.update(added)
            rejected = save_configuration(current, {})
            if rejected is not None:
                return rejected
        return json_response({**configuration(), "imported": len(added), "updated": updated})

    async def test_model(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        config = gateway.config
        name, model = data.get("connection"), data.get("model")
        conn = config.spec.connections.get(name) if isinstance(name, str) else None
        if conn is None or not isinstance(model, str) or model not in conn.models:
            return error("Unknown connection/model pair")
        adapter = gateway.adapter(conn.transport)
        started = time.perf_counter()
        pair = name, model
        body = {"model": f"{name}/{model}", "input": "Reply with OK.", "stream": conn.force_stream}
        rid = gateway.store.request(f"Model test: {name}/{model}", body)
        headers = {"x-request-id": str(rid)}
        credential = aid = upstream_status = sent = raw = projected = None
        status, outcome, detail = 500, "failure", "Model test failed"

        def received(code, _headers):
            nonlocal upstream_status
            upstream_status = code

        def submitted(payload):
            nonlocal sent
            sent = payload

        def observed(payload):
            nonlocal raw
            raw = payload

        try:
            deadline = asyncio.get_running_loop().time() + 30
            async with asyncio.timeout_at(deadline):
                credential = await gateway.select_credential(config, pair, ()) if conn.auth != "none" else None
                if conn.auth != "none" and credential is None:
                    status, outcome, detail = 503, "no_credentials", "No eligible upstream credential"
                else:
                    aid = gateway.store.attempt(rid, Target(connection=name, model=model),
                                                credential.id if credential is not None else None)
                    projected = await adapter.infer({"input": body["input"]}, model,
                                                    Upstream(conn.base_url or "", config.spec.max_upstream_bytes),
                                                    credential, conn.force_stream, deadline, None,
                                                    Services(gateway.client(config, credential), submitted, received, observed))
                    status, outcome, detail = 200, ("incomplete" if projected.get("status") == "incomplete"
                                                    else "success"), None
        except AttemptFailure as exc:
            status = 504 if exc.client_status == 504 else 502
            outcome = "timeout" if status == 504 else "failure"
            detail = f"Upstream HTTP {upstream_status}" if upstream_status is not None and upstream_status >= 400 else str(exc)
            if exc.diagnostics is not None:
                raw = failure_diagnostics(exc.diagnostics, credential, config.proxy_url(credential))
            message = raw.get("error", raw) if isinstance(raw, dict) else raw
            if isinstance(message, dict):
                message = message.get("message") or message.get("detail") or message.get("code") or message.get("type")
            if isinstance(message, str) and (message := " ".join(message.split())):
                detail += ": " + (message[:300] + "…" if len(message) > 300 else message)
        except (TimeoutError, httpx.TimeoutException):
            status, outcome, detail = 504, "timeout", "Model test timed out"
        except (httpx.HTTPError, ValueError, OverflowError, httpx.InvalidURL) as exc:
            status, detail = 502, f"Model test failed ({type(exc).__name__})"
        except asyncio.CancelledError:
            status, outcome, detail = 503, "cancelled", "Model test cancelled"
            raise
        finally:
            elapsed = time.perf_counter() - started
            if aid is not None:
                gateway.store.finished_attempt(aid, elapsed, "probe_" + outcome, upstream_status,
                                               raw, projected, detail, sent=sent)
            gateway.finish_request(rid, status, projected if status == 200 else {"error": detail}, [],
                                   pair if status == 200 else None, outcome)
        if status != 200:
            return error(f"{detail} (request #{rid})", status, headers=headers)
        return JSONResponse({"connection": name, "model": model, "latency_ms": round(elapsed * 1000, 1)},
                            headers=headers)

    async def test_proxy(request):
        data, rejected = await values(request, 8192)
        if rejected is not None:
            return rejected
        name = data.get("proxy")
        proxies = gateway.config.spec.proxies
        if not isinstance(name, str) or name not in proxies:
            return error("Unknown proxy", 404)
        started = time.perf_counter()
        try:
            async with (asyncio.timeout(10),
                        httpx.AsyncClient(proxy=proxies[name], trust_env=False, follow_redirects=False) as client,
                        client.stream("GET", "https://example.com/") as response):
                latency = (time.perf_counter() - started) * 1000
                response.raise_for_status()
        except (TimeoutError, httpx.TimeoutException):
            return error("Proxy test timed out", 504)
        except httpx.HTTPStatusError as exc:
            return error(f"Probe destination returned HTTP {exc.response.status_code}", 502)
        except (httpx.HTTPError, ValueError):
            return error("Could not reach the HTTPS probe destination through this proxy", 502)
        return json_response({"proxy": name, "latency_ms": round(latency, 1)})

    async def logs(request):
        before = request.query_params.get("before")
        if before is not None and (not re.fullmatch(r"[0-9]{1,19}", before) or not 0 < int(before) < 2**63):
            return error("Invalid request cursor")
        rows = gateway.store.list_requests(request.query_params.get("failed") == "1",
                                           int(before) if before is not None else None)
        next_before = str(rows[99]["id"]) if len(rows) > 100 else None
        rows = rows[:100]
        for row in rows:
            row["id"] = str(row["id"])
            row["selected"] = loads(row["selected"]) if row["selected"] is not None else None
        return json_response({"requests": rows, "next_before": next_before})

    async def detail(request):
        rid = request.path_params["rid"]
        if not re.fullmatch(r"[0-9]{1,19}", rid) or not 0 < int(rid) < 2**63:
            return error("Request not retained", 404)
        result = gateway.store.inspect(int(rid))
        if result is None:
            return error("Request not retained", 404)
        result["request"]["id"] = str(result["request"]["id"])
        for attempt in result["attempts"]:
            attempt["id"] = str(attempt["id"])
            attempt["request_id"] = str(attempt["request_id"])
        # The inference store round-trips escaped surrogate code points as ASCII JSON.
        return json_response(result)

    general_fields = {"retain_requests", "max_request_bytes", "max_upstream_bytes",
                      "cooldown_s", "max_cooldown_s", "on_demand_routes"}

    def configuration():
        return {"text": gateway.config.text, "transports": list(TRANSPORTS),
                "disabled_scopes": sorted(gateway.store.disabled()),
                "transport_capabilities": {name: capabilities(name) for name in TRANSPORTS},
                "catalogs": {name: sorted(ids) for name, ids in gateway.routing.catalogs.items()},
                "upstream": {name: [row.public() for row in rows]
                             for name, rows in gateway.config.credentials.items()},
                "account_checkboxes": {
                    row.id: fields for name, conn in gateway.config.spec.connections.items()
                    if conn.auth == "managed" for row in gateway.config.credentials[name]
                    if (fields := gateway.account_checkboxes(gateway.adapter(conn.transport), row))},
                "credential_selections": {name: list(selectors(name)) for name in TRANSPORTS}}

    async def config_page(request):
        if request.method in {"GET", "HEAD"}:
            return json_response(configuration())
        data, rejected = await values(request, 4 * 1024 * 1024)
        if rejected is not None:
            return rejected
        section, fields = data.get("section"), data.get("values")
        if section not in ("connections", "routes", "proxies", "general") or not isinstance(fields, dict):
            return error("Invalid configuration section")
        changes = data.get("upstream", {})
        if not isinstance(changes, dict) or (changes and section != "connections"):
            return error("Upstream credential changes belong to Connections")
        current = loads(gateway.config.text)
        if section == "general":
            if fields.keys() - general_fields:
                return error("Invalid general settings")
            for name in general_fields:
                current.pop(name, None)
            current.update(fields)
        else:
            if section == "routes" and "base_routes" in data and data["base_routes"] != current["routes"]:
                return error("Routes changed since you opened Configuration. Refresh and retry.", 409)
            if section == "connections" and "base_connections" in data and data["base_connections"] != current["connections"]:
                return error("Connections changed since you opened Configuration. Refresh and retry.", 409)
            current[section] = fields
            if section == "connections":
                gateway.prune_removed_targets(current)
        rejected = save_configuration(current, changes)
        return rejected if rejected is not None else json_response(configuration())

    def save_configuration(current, changes):
        try:
            if gateway.path.read_text(encoding="utf-8") != gateway.config.text:
                return error("Configuration file changed outside the UI. Apply it with SIGHUP, then refresh the browser.", 409)
            gateway.save_section(json.dumps(current, indent=2) + "\n", changes)
        except (ValueError, RecursionError) as exc:
            return error(str(exc))
        except (OSError, sqlite3.Error):
            return error("Unable to save configuration")
        return None

    app = Starlette(routes=[
        Route("/", shell), Route("/logs", shell), Route("/logs/{rid}", shell), Route("/config", shell),
        Route("/ui/{name}", static),
        Route("/api/auth", auth, methods=["GET", "POST"]), Route("/api/keys", keys, methods=["GET", "POST"]),
        Route("/api/dashboard", dashboard), Route("/api/requests", logs), Route("/api/requests/{rid}", detail),
        Route("/api/config", config_page, methods=["GET", "POST"]),
        Route("/api/action", action, methods=["POST"]), Route("/api/test-model", test_model, methods=["POST"]),
        Route("/api/managed-account", managed_account, methods=["POST"]),
        Route("/api/provider-action", provider_action, methods=["POST"]),
        Route("/api/import-models", import_models, methods=["POST"]),
        Route("/api/create-model-route", create_model_route, methods=["POST"]),
        Route("/api/test-proxy", test_proxy, methods=["POST"]),
    ])
    app.router.redirect_slashes = False

    async def secured(scope, receive, send):
        if scope["type"] != "http":
            return await app(scope, receive, send)

        async def send_secured(message):
            if message["type"] == "http.response.start":
                message["headers"] = [*message["headers"], *(
                    (k.encode(), v.encode()) for k, v in SECURITY_HEADERS.items()
                )]
            await send(message)

        request = Request(scope)
        request.state.session = sessions.get(request.cookies.get(cookie))
        path = scope["path"]
        if path.startswith("/api/") and path != "/api/auth" and request.state.session is None:
            return await error("Operator login required", 401)(scope, receive, send_secured)
        await app(scope, receive, send_secured)

    return secured
