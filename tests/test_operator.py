import asyncio
import json
import time
from contextlib import asynccontextmanager
from importlib.resources import files
from pathlib import Path

import httpx
import pytest

from estuary_gateway.credentials import digest
from estuary_gateway.gateway import Gateway
from estuary_gateway.ui import operator_app
from test_gateway import provision


ORIGIN = "http://127.0.0.1:8781"
INFERENCE = "inference-secret"
MODEL_RESPONSE = {"id": "resp_mock", "object": "response", "status": "completed", "output": []}


@pytest.fixture
def service(tmp_path):
    cfg = json.loads((Path(__file__).resolve().parents[1] / "example.json").read_text())
    path = tmp_path / "config.json"
    path.write_text(json.dumps(cfg))

    @asynccontextmanager
    async def run(handler=None):
        def offline(request):
            raise AssertionError(f"Unexpected outbound request: {request.method} {request.url}")

        gateway = Gateway(path, tmp_path / "requests.sqlite", httpx.MockTransport(handler or offline))
        with gateway.store.db:
            gateway.store.db.execute("INSERT OR IGNORE INTO client_credentials (id,label,token_hash) VALUES (?,?,?)",
                                     ("fixture", "Fixture", digest(INFERENCE)))
        app = operator_app(gateway)
        async with (gateway.lifespan(gateway.app),
                    httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=("192.0.2.10", 12345)), base_url=ORIGIN) as ui,
                    httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url="http://inference.test") as api):
            yield gateway, ui, api
    return run


async def sign_in(ui):
    state = (await ui.get("/api/auth")).json()
    signed = await ui.post("/api/auth", json={"action": "setup" if state["setup"] else "login",
                                 "username": "operator", "password": "test-password-long"})
    assert signed.status_code == 200, signed.text
    return signed


def test_operator_login_and_api_isolation(service):
    async def run():
        async with service() as (_, ui, api):
            for path in ("/api/dashboard", "/api/config", "/api/requests", "/api/keys"):
                assert (await ui.get(path)).status_code == 401
            signed = await sign_in(ui)
            assert "httponly" in signed.headers["set-cookie"].lower()
            assert "samesite=strict" in signed.headers["set-cookie"].lower()
            assert (await ui.get("/api/dashboard")).status_code == 200
            assert (await ui.get("/api/config")).status_code == 200
            assert (await ui.get("/api/dashboard", headers={"host": "192.0.2.20:8781"})).status_code == 200
            assert (await ui.get("/api/dashboard", headers={"host": "ops.example.test:8781"})).status_code == 200
            assert (await api.get("/v1/models")).status_code == 401
            assert (await api.get("/v1/models", headers={"authorization": "Bearer " + INFERENCE})).status_code == 200
            assert (await api.get("/api/config")).status_code == 404
            assert (await ui.get("/v1/models")).status_code == 404
            for path in ("/", "/logs", "/logs/1", "/config"):
                shell = await ui.get(path)
                assert shell.status_code == 200 and 'src="/ui/vue.global.prod.js"' in shell.text
                assert 'src="/ui/app.js"' in shell.text and "https://" not in shell.text
                assert 'href="/ui/favicon.svg"' in shell.text
                assert "img-src 'self'" in shell.headers["content-security-policy"]
                assert "unsafe-" not in shell.headers["content-security-policy"]
                assert "frame-ancestors 'none'" in shell.headers["content-security-policy"]
            for name, typ in (("app.js", "text/javascript"), ("vue.global.prod.js", "text/javascript"), ("app.css", "text/css"),
                          ("logo.svg", "image/svg+xml"), ("favicon.svg", "image/svg+xml")):
                asset = await ui.get("/ui/" + name)
                assert asset.status_code == 200 and asset.headers["content-type"].startswith(typ)
                assert asset.content == files("ui").joinpath(name).read_bytes()
                assert asset.headers["x-content-type-options"] == "nosniff"
            assert (await ui.get("/ui/__init__.py")).status_code == 404
    asyncio.run(run())


def test_mutations_require_login_and_json(service):
    async def run():
        async with service() as (gw, ui, _):
            for path in ("/api/action", "/api/provider-action", "/api/config", "/api/import-models", "/api/create-model-route", "/api/test-model", "/api/test-proxy", "/api/keys"):
                assert (await ui.post(path, json={})).status_code == 401
            await sign_in(ui)
            action = {"connection": "native", "action": "disable"}
            assert (await ui.post("/api/action", data=action)).status_code == 415
            assert (await ui.post("/api/action", json=[])).status_code == 400
            assert (await ui.post("/api/action", json={"invalid": "x" * 8192})).status_code == 413
            assert gw.store.disabled() == set()
            assert (await ui.post("/api/action", json=action)).status_code == 200
            assert gw.store.disabled() == {("native", "")}
    asyncio.run(run())


def test_live_route_scores_quota_and_scoped_actions(service):
    async def run():
        async with service() as (gw, ui, _):
            conn, model = ("native", ""), ("native", "native-demo")
            now = time.time()
            gw.routing.busy[model] = 2
            account, = provision(gw, "native", {"label": "Account", "key": "pool-test", "model_quotas": {
                "native-demo": {"requests": 2, "window_s": 60}}})
            scope = account.id, model[1]
            gw.routing.credential_pending[scope] = 1
            gw.store.cap(*scope, "headers", 2, now + 30, now)
            gw.sync_status[("native", "catalog")] = {"ok": True, "at": now}
            await sign_in(ui)
            data = (await ui.get("/api/dashboard")).json()
            assert data["sync"] == [{"connection": "native", "kind": "catalog", "ok": True, "at": now}]
            route = next(r for r in data["routes"] if r["name"] == "demo-auto")
            target = route["targets"][0]
            assert target["skip"] == ["capacity"] and target["score"] is not None and target["components"]
            quota = data["connections"][0]["credentials"][0]["scopes"][0]["quota"]
            assert quota["available"] == 1 and quota["provider_caps"][0]["source"] == "headers"
            gw.routing.throttle[conn] = 3, now + 60
            gw.routing.throttle[model] = 2, now + 60

            async def action(scope, mode):
                return await ui.post("/api/action", json={"connection": scope[0], "model": scope[1], "action": mode})

            assert (await action(("native", "unknown"), "disable")).status_code == 400
            assert (await action(model, "disable")).status_code == 200
            assert (await action(conn, "disable")).status_code == 200
            assert (await ui.get("/api/config")).json()["disabled_scopes"] == [list(conn), list(model)]
            assert (await action(model, "enable")).status_code == 200
            assert (await ui.get("/api/config")).json()["disabled_scopes"] == [list(conn)]
            snap = (await ui.get("/api/dashboard")).json()
            scopes = next(c["scopes"] for c in snap["connections"] if c["name"] == "native")
            assert scopes[0]["disabled"] and scopes[1]["connection_disabled"] and not scopes[1]["disabled"]
            assert (await action(model, "reset")).status_code == 200
            assert conn in gw.routing.throttle and model not in gw.routing.throttle
            assert (await action(conn, "reset")).status_code == 200
            assert (await action(conn, "enable")).status_code == 200
            assert gw.store.disabled() == set() and not gw.routing.throttle
            assert gw.store.caps(*scope, now)[0]["remaining"] == 2
    asyncio.run(run())


def test_dashboard_uses_configured_connection_order(service):
    async def run():
        async with service() as (gw, ui, _):
            await sign_in(ui)
            connections = json.loads(gw.config.text)["connections"]
            connections["native"]["sort_order"] = 20
            connections["compatible"]["sort_order"] = 10
            connections["tie"] = {**connections["compatible"]}
            saved = await ui.post("/api/config", json={"section": "connections", "values": connections})
            assert saved.status_code == 200, saved.text
            for name in ("tie", "native", "compatible"):
                gw.sync_status[name, "catalog"] = {"ok": True, "at": time.time()}
            gw.sync_status["compatible", "quota"] = {"ok": True, "at": time.time()}
            snapshot = (await ui.get("/api/dashboard")).json()
            assert [row["name"] for row in snapshot["connections"]] == ["compatible", "tie", "native"]
            assert [(row["connection"], row["kind"]) for row in snapshot["sync"]] == [
                ("compatible", "catalog"), ("compatible", "quota"), ("tie", "catalog"), ("native", "catalog")]

    asyncio.run(run())


def test_config_save_is_section_scoped(service):
    async def run():
        async with service() as (gw, ui, api):
            await sign_in(ui)
            data = (await ui.get("/api/config")).json()
            assert INFERENCE not in data["text"]
            cfg = json.loads(data["text"])
            original = json.loads(data["text"])
            cfg["routes"]["operator-route"] = cfg["routes"].pop("demo")
            old = gw.config
            invalid = await ui.post("/api/config", json={"section": "connections", "values": {"invalid": {}}})
            assert invalid.status_code == 400 and gw.config is old and gw.path.read_text() == old.text
            saved = await ui.post("/api/config", json={"section": "routes", "values": cfg["routes"]})
            assert saved.status_code == 200
            assert json.loads(gw.path.read_text()) == {**original, "routes": cfg["routes"]}
            saved = await ui.post("/api/config", json={"section": "general", "values": {"retain_requests": 101}})
            assert saved.status_code == 200
            assert json.loads(saved.json()["text"])["routes"] == cfg["routes"]
            models = await api.get("/v1/models", headers={"authorization": "Bearer " + INFERENCE})
            assert {m["id"] for m in models.json()["data"]} == {"operator-route", "demo-auto"}
            gw.path.write_text("broken")
            assert (await ui.get("/api/config")).json()["text"] == gw.config.text
            assert (await ui.post("/api/config", json={"section": "general", "values": {}})).status_code == 409
            assert gw.path.read_text() == "broken" and gw.config.spec.retain_requests == 101
            assert (await ui.post("/api/config", json={"action": "reload"})).status_code == 400
            cfg["retain_requests"] = 102
            gw.path.write_text(json.dumps(cfg))
            gw.apply()
            assert gw.config.spec.retain_requests == 102
    asyncio.run(run())


def test_on_demand_routes_persist_and_use_connection_order(service):
    seen = []

    def upstream(request):
        seen.append(request.url.port)
        return httpx.Response(200, json=MODEL_RESPONSE)

    async def run():
        headers = {"authorization": "Bearer " + INFERENCE}
        async with service(upstream) as (gw, ui, api):
            await sign_in(ui)
            cfg = json.loads(gw.config.text)
            old_routes = cfg["routes"].copy()
            native = cfg["connections"]["native"]
            native.update(sort_order=20)
            native["models"].update({"shared": {}, "future": {}, "demo": {}})
            earlier = {**native, "base_url": "http://127.0.0.1:9003/v1", "sort_order": 10}
            cfg["connections"]["earlier"] = earlier
            cfg["connections"]["tie"] = {**earlier, "base_url": "http://127.0.0.1:9004/v1"}
            gw.apply(json.dumps(cfg))

            async def request(name):
                return await api.post("/v1/responses", headers=headers, json={"model": name, "input": "hi"})

            assert (await request("demo")).status_code == 200 and seen[-1] == 9001
            assert (await request("Shared")).status_code == 404
            assert (await request("shared")).status_code == 200 and seen[-1] == 9003
            routes = json.loads(gw.path.read_text())["routes"]
            assert routes["shared"] == {"strategy": "priority", "targets": [
                {"connection": conn, "model": "shared"} for conn in ("earlier", "tie", "native")
            ]}
            assert {m["id"] for m in (await api.get("/v1/models", headers=headers)).json()["data"]} == {*old_routes, "shared"}
            stale = await ui.post("/api/config", json={"section": "routes", "values": old_routes, "base_routes": old_routes})
            assert stale.status_code == 409
            native["sort_order"] = 0
            assert (await ui.post("/api/config", json={"section": "connections", "values": cfg["connections"]})).status_code == 200
            assert (await request("shared")).status_code == 200 and seen[-1] == 9003
            assert (await request("future")).status_code == 200 and seen[-1] == 9001
            assert (await ui.post("/api/config", json={"section": "general", "values": {"on_demand_routes": False}})).status_code == 200
            assert (await request("native-demo")).status_code == 404
        async with service(upstream) as (gw, _, api):
            assert list(t.connection for t in gw.config.spec.routes["shared"].targets) == ["earlier", "tie", "native"]
            assert (await api.post("/v1/responses", headers=headers, json={"model": "shared", "input": "hi"})).status_code == 200
            assert seen[-1] == 9003

    asyncio.run(run())


@pytest.mark.parametrize("on_demand_routes", [True, False])
def test_create_model_route_without_inference(service, on_demand_routes):
    async def run():
        async with service() as (gw, ui, _):
            await sign_in(ui)
            cfg = json.loads(gw.config.text)
            cfg["on_demand_routes"] = on_demand_routes
            cfg["connections"]["native"]["sort_order"] = 10
            cfg["connections"]["compatible"]["models"]["native-demo"] = {}
            gw.apply(json.dumps(cfg))
            payload = {"connection": "native", "model": "native-demo"}
            path = "/api/create-model-route"
            assert (await ui.post(path, json={**payload, "model": "missing"})).status_code == 404
            result = await ui.post(path, json=payload)
            assert result.status_code == 200
            assert json.loads(result.json()["text"]) == json.loads(gw.path.read_text())
            assert [t.connection for t in gw.config.spec.routes["native-demo"].targets] == ["compatible", "native"]
            saved = gw.config
            assert (await ui.post(path, json=payload)).status_code == 200 and gw.config is saved
            assert gw.config.spec.on_demand_routes is on_demand_routes
            assert (await ui.get("/api/requests")).json()["requests"] == []

    asyncio.run(run())


def test_removed_models_prune_routes_on_save_and_reload(service):
    async def run():
        async with service() as (gw, ui, _):
            await sign_in(ui)
            cfg = json.loads(gw.config.text)
            cfg["routes"]["only-native"] = {"targets": [cfg["routes"]["demo"]["targets"][0]]}
            gw.apply(json.dumps(cfg))
            expected = {name: {**route, "targets": route["targets"][1:]} for name, route in cfg["routes"].items()
                        if name != "only-native"}
            cfg["connections"]["native"]["models"].clear()
            saved = await ui.post("/api/config", json={"section": "connections", "values": cfg["connections"]})
            assert saved.status_code == 200
            assert json.loads(saved.json()["text"])["routes"] == expected
            cfg = json.loads(gw.config.text)
            del cfg["connections"]["compatible"]
            gw.path.write_text(json.dumps(cfg))
            gw.apply()
            assert not gw.config.spec.routes
            assert json.loads(gw.path.read_text())["routes"] == {}

    asyncio.run(run())


def test_catalog_discovery_and_model_setup_are_independent_of_routes(service):
    async def run():
        async with service() as (gw, ui, api):
            await sign_in(ui)
            gw.routing.catalogs["native"] = {"native-demo", "discovered"}
            data = (await ui.get("/api/config")).json()
            assert data["catalogs"] == {"native": ["discovered", "native-demo"]}
            cfg = json.loads(data["text"])
            assert "discovered" not in cfg["connections"]["native"]["models"]
            routes = json.loads(json.dumps(cfg["routes"]))
            target = {"connection": "native", "model": "discovered"}
            cfg["routes"]["demo"]["targets"].append(target)

            async def save(section="routes"):
                return await ui.post("/api/config", json={"section": section, "values": cfg[section]})

            assert (await save()).status_code == 400
            cfg["routes"] = routes
            cfg["connections"]["native"]["models"].update(discovered={}, manual={})
            assert (await save("connections")).status_code == 200
            assert json.loads(gw.config.text)["routes"] == routes
            cfg["routes"]["demo"]["targets"].append(target)
            assert (await save()).status_code == 200
            models = await api.get("/v1/models", headers={"authorization": "Bearer " + INFERENCE})
            assert {m["id"] for m in models.json()["data"]} == {"demo", "demo-auto"}
    asyncio.run(run())


@pytest.mark.parametrize("failed", [False, True])
def test_request_log_pagination(service, failed):
    async def run():
        async with service() as (gw, ui, _):
            await sign_in(ui)

            def add(i):
                rid = gw.store.request("demo", {})
                success = i % 2 == 0
                gw.store.finish(rid, 200 if success else 502, {}, [], None,
                                "success" if success else "upstream_error")
                return str(rid)

            expected = []
            for i in range(405):
                rid = add(i)
                if not failed or i % 2:
                    expected.append(rid)
            expected.reverse()
            params = {"failed": str(int(failed))}
            seen = []
            while True:
                response = await ui.get("/api/requests", params=params)
                assert response.status_code == 200
                page = response.json()
                ids = [row["id"] for row in page["requests"]]
                assert ids == expected[len(seen):len(seen) + 100]
                if not seen:
                    add(1)  # New requests do not shift the next page.
                seen.extend(ids)
                if page["next_before"] is None:
                    break
                assert len(ids) == 100 and page["next_before"] == ids[-1]
                params["before"] = page["next_before"]
            assert seen == expected
            for bad in ("", "0", "-1", "nope", "9223372036854775808"):
                assert (await ui.get("/api/requests", params={"before": bad})).status_code == 400
    asyncio.run(run())


def test_proxy_probe_uses_saved_proxy_and_reports_latency(service, monkeypatch):
    async def run():
        async with service() as (_, ui, _):
            await sign_in(ui)
            proxy = "socks5://127.0.0.1:1080"
            assert (await ui.post("/api/config", json={"section": "proxies", "values": {"local": proxy}})).status_code == 200
            assert (await ui.post("/api/test-proxy", json={"proxy": "missing"})).status_code == 404
            client_type = httpx.AsyncClient
            upstream_status = 200

            def client(**kwargs):
                assert kwargs == {"proxy": proxy, "trust_env": False, "follow_redirects": False}

                def probe(request):
                    assert request.method == "GET" and str(request.url) == "https://example.com/"
                    return httpx.Response(upstream_status)

                return client_type(transport=httpx.MockTransport(probe))

            monkeypatch.setattr(httpx, "AsyncClient", client)
            response = await ui.post("/api/test-proxy", json={"proxy": "local"})
            assert response.status_code == 200
            assert response.json()["proxy"] == "local" and response.json()["latency_ms"] >= 0
            upstream_status = 503
            assert (await ui.post("/api/test-proxy", json={"proxy": "local"})).status_code == 502
    asyncio.run(run())


def test_import_models_saves_new_models_without_changing_routes(service):
    def catalog(request):
        assert request.url.port == 9001 and request.url.path == "/v1/models"
        return httpx.Response(200, json={"data": [
            {"id": "native-demo", "limit": {"input": 90_000}},
            {"id": "vendor/model", "limit": {"context": 100_000, "output": 10_000}},
            {"id": "vendor/model"},
            {"id": "second-model", "limit": {"context": True, "output": -1}},
            {"id": ""}, {"id": "x" * 257},
        ]})

    async def run():
        async with service(catalog) as (gw, ui, _):
            await sign_in(ui)
            original = json.loads(gw.config.text)
            expected = json.loads(gw.config.text)
            models = expected["connections"]["native"]["models"]
            models["native-demo"]["input_limit"] = 90_000
            models.update({"vendor/model": {"catalog_managed": True, "context_limit": 100_000, "output_limit": 10_000},
                           "second-model": {"catalog_managed": True}})
            payload = {"connection": "native"}
            result = await ui.post("/api/import-models", json=payload)
            assert result.status_code == 200 and result.json()["imported"] == 2 and result.json()["updated"] == 1
            assert json.loads(result.json()["text"]) == json.loads(gw.path.read_text()) == expected
            assert set(gw.config.spec.connections["native"].models) == {"native-demo", "vendor/model", "second-model"}
            assert not gw.routing.catalogs
            after = gw.config
            again = await ui.post("/api/import-models", json=payload)
            assert again.status_code == 200 and again.json()["imported"] == 0 and gw.config is after
            gw.path.write_text(json.dumps(original))
        async with service(catalog) as (gw, ui, _):
            await sign_in(ui)
            gw.path.write_text(json.dumps({**original, "retain_requests": 99}))
            assert (await ui.post("/api/import-models", json=payload)).status_code == 409
            assert json.loads(gw.path.read_text())["retain_requests"] == 99
            assert json.loads(gw.config.text) == original

    asyncio.run(run())


def test_request_inspection_discovery_and_model_probe(service):
    seen = []

    def mock(request):
        seen.append((request.method, request.url.path))
        if request.url.port == 9002:
            return httpx.Response(503, json={"error": {"message": "upstream chain exhausted",
                                                       "source": "Meta AI", "error_class": "rate_limit",
                                                       "authorization": "must-not-be-logged"}})
        assert request.headers["authorization"] == "Bearer provider-secret"
        if request.url.path.endswith("/models"):
            return httpx.Response(200, json={"data": [{"id": "native-demo"}]})
        assert json.loads(request.content)["model"] == "native-demo"
        return httpx.Response(200, json=MODEL_RESPONSE)

    async def run():
        async with service(mock) as (gw, ui, api):
            provision(gw, "native", {"label": "Test provider", "key": "provider-secret"})
            await sign_in(ui)
            listed_models = await ui.post("/api/import-models", json={"connection": "native"})
            assert listed_models.status_code == 200 and listed_models.json()["imported"] == 0
            assert not gw.routing.catalogs
            native = await ui.post("/api/test-model", json={"connection": "native", "model": "native-demo"})
            assert native.status_code == 200 and native.json()["latency_ms"] >= 0
            failed = await ui.post("/api/test-model", json={"connection": "compatible", "model": "chat-demo"})
            assert failed.status_code == 502 and "Upstream HTTP 503: upstream chain exhausted" in failed.json()["error"]
            assert "must-not-be-logged" not in failed.text
            assert (await ui.post("/api/test-model", json={"connection": "native", "model": "missing"})).status_code == 400
            assert (await ui.post("/api/test", json={"connection": "native"})).status_code == 404
            probes = (await ui.get("/api/requests")).json()["requests"]
            assert [row["id"] for row in probes] == [failed.headers["x-request-id"], native.headers["x-request-id"]]
            assert [row["route"] for row in probes] == ["Model test: compatible/chat-demo", "Model test: native/native-demo"]
            failure = (await ui.get("/api/requests/" + probes[0]["id"])).json()
            attempt, = failure["attempts"]
            assert failure["request"]["status"] == 502 and attempt["status"] == 503
            assert attempt["detail"] == "Upstream HTTP 503: upstream chain exhausted"
            assert attempt["sent"]["model"] == "chat-demo"
            assert attempt["raw"] == {"error": {"message": "upstream chain exhausted", "source": "Meta AI",
                                                 "error_class": "rate_limit", "authorization": "[redacted]"}}
            assert not attempt["charged"] and "must-not-be-logged" not in json.dumps(failure)
            success = (await ui.get("/api/requests/" + probes[1]["id"])).json()
            attempt, = success["attempts"]
            assert attempt["status"] == 200 and attempt["raw"] == attempt["projected"] == MODEL_RESPONSE
            assert not attempt["charged"] and gw.store.stats("native", "native-demo")[2] == 0
            assert gw.store.stats("compatible", "chat-demo")[2] == 0
            text = '<img src=x onerror="window.wasExecuted=true">'
            headers = {"authorization": "Bearer " + INFERENCE}
            req = {"model": "demo-auto", "input": text}
            passed = await api.post("/v1/responses", json=req, headers=headers)
            missing = await api.post("/v1/responses", json={"model": "unknown", "input": "hi"}, headers=headers)
            assert passed.status_code == 200 and missing.status_code == 404
            rid = passed.headers["x-request-id"]
            result = (await ui.get("/api/requests/" + rid)).json()
            row, attempt = result["request"], result["attempts"][0]
            assert row["body"] == req and row["result"] == MODEL_RESPONSE
            assert row["decisions"] and row["selected"] == ["native", "native-demo"]
            assert attempt["sent"]["input"] == text and attempt["raw"] == attempt["projected"] == MODEL_RESPONSE
            assert attempt["charged"] and attempt["elapsed"] >= 0
            listed = (await ui.get("/api/requests")).json()["requests"]
            assert len(listed) == 4 and listed[1]["selected"] == row["selected"]
            assert listed[0]["elapsed"] is None
            assert listed[1]["elapsed"] == attempt["elapsed"]
            target = gw.config.spec.routes["demo-auto"].targets[0]
            aid = gw.store.attempt(int(rid), target, None)
            gw.store.finished_attempt(aid, 1.25, "failure", 503, None, None, None)
            updated = (await ui.get("/api/requests")).json()["requests"]
            assert updated[1]["elapsed"] == pytest.approx(attempt["elapsed"] + 1.25)
            failures = (await ui.get("/api/requests?failed=1")).json()["requests"]
            assert [row["id"] for row in failures] == [missing.headers["x-request-id"], failed.headers["x-request-id"]]
            assert (await ui.get("/api/requests/9223372036854775808")).status_code == 404
            assert (await ui.get("/api/requests/9999")).status_code == 404
            assert seen == [("GET", "/v1/models"), ("POST", "/v1/responses"),
                            ("POST", "/v1/chat/completions"), ("POST", "/v1/responses")]
    asyncio.run(run())


def test_operator_enrollment_logout_and_restart(service):
    async def run():
        async with service() as (gw, ui, api):
            auth = (await ui.get("/api/auth")).json()
            setup = {"action": "setup", "username": "operator", "password": "test-password-long"}
            assert auth["setup"] and not auth["authenticated"]
            enrolled = await ui.post("/api/auth", json=setup, headers={"host": "ops.example.test:8781"})
            assert enrolled.status_code == 200
            assert gw.credentials.operator()["password"] != setup["password"].encode()
            assert (await ui.post("/api/auth", json=setup)).status_code == 409
            issued = ui.cookies.get("estuary_operator")
            assert (await ui.post("/api/auth", json={"action": "logout"})).status_code == 200
            assert (await ui.get("/api/config", headers={"cookie": f"estuary_operator={issued}"})).status_code == 401
            await sign_in(ui)
            prior_cookie = ui.cookies.get("estuary_operator")
            row, = gw.store.db.execute("SELECT token_hash, expires_at FROM operator_sessions").fetchall()
            assert row["token_hash"] == digest(prior_cookie)
            assert time.time() < row["expires_at"] <= time.time() + 8 * 3600
            assert (await api.get("/v1/models", headers={"authorization": "Bearer " + prior_cookie})).status_code == 401
        async with service() as (gw, ui, _):
            ui.cookies.set("estuary_operator", prior_cookie)
            assert (await ui.get("/api/config")).status_code == 200
            assert (await ui.get("/api/auth")).json() == {"setup": False, "authenticated": True}
            assert (await ui.post("/api/auth", json={"action": "logout"})).status_code == 200
            assert (await ui.get("/api/config", headers={"cookie": f"estuary_operator={prior_cookie}"})).status_code == 401
            await sign_in(ui)
            with gw.store.db:
                gw.store.db.execute("UPDATE operator_sessions SET expires_at=?", (time.time() - 1,))
            assert (await ui.get("/api/config")).status_code == 401
            await sign_in(ui)
            assert gw.store.db.execute("SELECT COUNT(*) FROM operator_sessions").fetchone()[0] == 1
    asyncio.run(run())


def test_managed_key_lifecycle(service):
    async def model_status(api, token):
        return (await api.get("/v1/models", headers={"authorization": "Bearer " + token})).status_code

    async def run():
        async with service() as (gw, ui, api):
            await sign_in(ui)

            async def key(action, status=200, **fields):
                result = await ui.post("/api/keys", json={"action": action, **fields})
                assert result.status_code == status, result.text
                return result.json()

            one = await key("create_client", 201, label="First")
            two = await key("create_client", 201, label="Second")
            assert await model_status(api, one["token"]) == await model_status(api, two["token"]) == 200
            await key("rename_client", id=two["id"], label="Renamed")
            await key("revoke_client", id=one["id"])
            assert await model_status(api, one["token"]) == 401
            assert await model_status(api, two["token"]) == await model_status(api, INFERENCE) == 200
            await key("set_upstream", 400, connection="native", label="Wrong", key=two["token"])
            listed = await ui.get("/api/keys")
            assert set(listed.json()) == {"clients"}
            assert next(k["label"] for k in listed.json()["clients"] if k["id"] == two["id"]) == "Renamed"
            assert all(value not in listed.text for value in (one["token"], two["token"]))
        async with service() as (gw, ui, api):
            assert await model_status(api, one["token"]) == 401
            assert await model_status(api, two["token"]) == 200
            await sign_in(ui)
            assert (await ui.post("/api/keys", json={"action": "revoke_client", "id": "fixture"})).status_code == 200
            assert await model_status(api, INFERENCE) == 401
            assert await model_status(api, two["token"]) == 200
    asyncio.run(run())


def test_operator_credential_pools(service, monkeypatch):
    async def run():
        async with service() as (gw, ui, _):
            await sign_in(ui)
            initial = (await ui.get("/api/config")).json()
            assert initial["upstream"] == {"native": [], "compatible": []}
            assert initial["credential_selections"] == {name: (["reset-aware"] if name == "codex" else ["priority", "round-robin"])
                                                       for name in initial["transports"]}
            assert initial["transport_capabilities"]["codex"] == {
                "auth": ["managed"], "proxy": True, "base_url": False, "http": True,
                "catalog": True, "quota": False, "managed": True,
                "availability": True}
            assert initial["transport_capabilities"]["responses"]["base_url"] is True
            values = json.loads(initial["text"])["connections"]
            values["native"]["auth"] = "api_key"
            proxy = "socks5://127.0.0.1:1080"
            assert (await ui.post("/api/config", json={"section": "proxies", "values": {"local": proxy}})).status_code == 200

            async def save(rows):
                return await ui.post("/api/config", json={"section": "connections", "values": values,
                                                          "upstream": {"native": rows, "compatible": []}})

            assert (await save([{"label": "Wrong", "key": INFERENCE}])).status_code == 400
            assert (await save([{"label": "Wrong", "key": "x", "proxy": "missing"}])).status_code == 400
            assert (await save([{"label": "Wrong", "key": "x", "model_quotas": {"missing": {}}}])).status_code == 400
            for label, key, expected in [
                ("Primary", " ", "Enter an upstream API key"),
                ("Primary", "Bearer fixture-key", "Enter the API key alone"),
                ("Primary", "fixture\nkey", "Enter the API key alone"),
                ("x" * 129, "fixture-key", "Enter a printable credential label"),
            ]:
                rejected = await save([{"label": label, "key": key}])
                assert rejected.status_code == 400 and expected in rejected.json()["error"]
                assert "fixture-key" not in rejected.text and not gw.config.pool("native")
            primary = {"label": "Primary", "key": "  provider-one\t\n", "proxy": "local", "quota": {"requests": 2, "window_s": 60}}
            backup = {"label": "Backup", "key": "provider-two", "model_quotas": {"native-demo": {"requests": 1, "window_s": 60}}}
            added = await save([primary, backup])
            assert added.status_code == 200, added.text
            assert gw.config.pool("native")[0].secret == "provider-one"
            one, two = added.json()["upstream"]["native"]
            assert one["id"] != two["id"] and gw.config.proxy_url(gw.config.pool("native")[0]) == proxy
            for response in (added, await ui.get("/api/config"), await ui.get("/api/dashboard"), await ui.get("/api/keys")):
                assert "provider-one" not in response.text and "provider-two" not in response.text
            assert "provider-one" not in gw.path.read_text()
            assert (await ui.post("/api/config", json={"section": "proxies", "values": {}})).status_code == 400
            assert (await save([one, one])).status_code == 400
            assert (await ui.post("/api/config", json={"section": "connections", "values": values,
                "upstream": {"compatible": [one]}})).status_code == 400
            changed = [{**two, "label": "First"}, {**one, "key": "replacement", "proxy": None}]
            old = gw.config
            def fail_write(*args):
                raise OSError("simulated write failure")
            with monkeypatch.context() as patch:
                patch.setattr("estuary_gateway.gateway.atomic_save", fail_write)
                assert (await save(changed)).status_code == 400
                assert gw.config is old and [r.id for r in gw.credentials.upstream()["native"]] == [one["id"], two["id"]]
            saved = await save(changed)
            assert saved.status_code == 200, saved.text
            assert [r.id for r in gw.config.pool("native")] == [two["id"], one["id"]]
        async with service() as (gw, ui, _):
            assert [(r.id, r.secret) for r in gw.config.pool("native")] == [(two["id"], "provider-two"), (one["id"], "replacement")]
            await sign_in(ui)
            emptied = await save([])
            assert emptied.status_code == 200 and not gw.config.pool("native")
            assert not gw.credentials.upstream()
    asyncio.run(run())


def test_rolling_limit_editor_display_validation_and_restart(service):
    async def run():
        upstream = lambda request: httpx.Response(200, json=MODEL_RESPONSE)
        async with service(upstream) as (gw, ui, api):
            await sign_in(ui)
            values = json.loads((await ui.get("/api/config")).json()["text"])["connections"]
            values["native"]["auth"] = "api_key"

            async def save(row):
                return await ui.post("/api/config", json={"section": "connections", "values": values,
                                                          "upstream": {"native": [row], "compatible": []}})

            for invalid in ({"requests": 0, "window_s": 60}, {"requests": 1, "window_s": 0},
                            {"requests": 1.5, "window_s": 60}, {"requests": 1}):
                failed = await save({"label": "Invalid", "key": "provider", "rolling_limits": [invalid]})
                assert failed.status_code == 400 and not gw.config.pool("native")
            failed = await save({"label": "Invalid", "key": "provider",
                                 "model_rolling_limits": {"missing": [{"requests": 1, "window_s": 60}]}})
            assert failed.status_code == 400
            saved = await save({"label": "Rolling", "key": "provider",
                                "rolling_limits": [{"requests": 2, "window_s": 60},
                                                   {"requests": 10, "window_s": 60},
                                                   {"requests": 500, "window_s": 86400}],
                                "model_rolling_limits": {"native-demo": [{"requests": 1, "window_s": 30}]}})
            assert saved.status_code == 200, saved.text
            public = saved.json()["upstream"]["native"][0]
            assert public["rolling_limits"] == [{"requests": 2, "window_s": 60},
                                                {"requests": 10, "window_s": 60},
                                                {"requests": 500, "window_s": 86400}]
            assert public["model_rolling_limits"] == {"native-demo": [{"requests": 1, "window_s": 30}]}
            assert "key" not in public and "secret" not in public
            script = (await ui.get("/ui/app.js")).text
            assert "Credential-wide rolling limits" in script and "Credential rolling limits for this model" in script
            assert "Add model rolling limits" not in script
            assert "https://example.com/v1" in script
            assert "rolling limit" in script and "rolling_requests" in script
            account, = gw.config.pool("native")
            gw.routing.rolling_pending[account.id, ""] = 1
            before = time.time()
            dashboard = (await ui.get("/api/dashboard")).json()
            after = time.time()
            scopes = dashboard["connections"][0]["credentials"][0]["scopes"]
            account_rules = [scope["rolling"] for scope in scopes if scope["model"] is None]
            assert [rule["limit"] for rule in account_rules] == [2, 10, 500]
            assert all(rule["pending"] == 1 and rule["next_release"] is None for rule in account_rules)
            model_rules = [scope["rolling"] for scope in scopes if scope["model"] == "native-demo"]
            assert len(model_rules) == 1 and model_rules[0]["limit"] == 1
            assert before - 30 <= model_rules[0]["window_start"] <= after - 30
            response = await api.post("/v1/responses", headers={"authorization": "Bearer " + INFERENCE},
                                      json={"model": "demo", "input": "hi"})
            assert response.status_code == 200
            cfg = json.loads(gw.config.text)
        async with service(upstream) as (gw, ui, _):
            account, = gw.config.pool("native")
            assert [limit.model_dump() for limit in account.rolling_limits] == [
                {"requests": 2, "window_s": 60}, {"requests": 10, "window_s": 60},
                {"requests": 500, "window_s": 86400}]
            assert [limit.model_dump() for limit in account.model_rolling_limits["native-demo"]] == [
                {"requests": 1, "window_s": 30}]
            await sign_in(ui)
            rolling = [scope["rolling"] for scope in
                       (await ui.get("/api/dashboard")).json()["connections"][0]["credentials"][0]["scopes"]
                       if scope["model"] is None]
            assert [(rule["used"], rule["available"]) for rule in rolling] == [(1, 1), (1, 9), (1, 499)]
            assert all(rule["next_release"] is not None for rule in rolling)
            assert all(0 < rule["next_release"] - time.time() <= rule["window_s"] + 1 for rule in rolling)
    asyncio.run(run())
