import asyncio
import json
import re
import sqlite3
import time
from contextlib import asynccontextmanager, nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from estuary_gateway import __main__ as cli, gateway as gateway_module
from estuary_gateway.credentials import digest
from estuary_gateway.config import RollingLimit
from estuary_gateway.gateway import Gateway
from estuary_gateway.ui import operator_app

KEY = {"Authorization": "Bearer fake-client"}
NATIVE = {"id": "resp_mock", "object": "response", "status": "completed", "output": []}
CHAT = {"id": "chat_mock", "model": "chat-demo", "choices": [
    {"index": 0, "message": {"role": "assistant", "content": "backup"}, "finish_reason": "stop"}]}


def config():
    return json.loads((Path(__file__).parents[1] / "example.json").read_text())


def event(body):
    return f"data: {json.dumps(body)}\r\n\r\n".encode()


def chunk(delta, stop=None):
    return event({"id": "chat_mock", "choices": [{"index": 0, "delta": delta, "finish_reason": stop}]})


class Stream(httpx.AsyncByteStream):
    def __init__(self, *items):
        self.items = items
        self.closed = False

    async def __aiter__(self):
        for item in self.items:
            if isinstance(item, bytes):
                yield item
            else:
                await item.wait()

    async def aclose(self):
        self.closed = True


def sse(*items):
    return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=Stream(*items))


@pytest.fixture
def service(tmp_path):

    @asynccontextmanager
    async def run(handler, cfg=None):
        path = tmp_path / "config.json"
        path.write_text(json.dumps(cfg or config()))
        gw = Gateway(path, tmp_path / "logs.sqlite", httpx.MockTransport(handler))
        with gw.store.db:
            gw.store.db.execute("INSERT OR IGNORE INTO client_credentials (id,label,token_hash) VALUES (?,?,?)",
                                ("test", "Test", digest("fake-client")))
        async with gw.lifespan(gw.app), httpx.AsyncClient(transport=httpx.ASGITransport(app=gw.app),
                                                          base_url="http://api.test") as api:
            yield gw, api
    return run


def provision(gw, name, *rows):
    cfg = json.loads(gw.config.text)
    cfg["connections"][name]["auth"] = "api_key"
    gw.save_section(json.dumps(cfg), {name: list(rows)})
    return gw.config.pool(name)


def post(api, **kwargs):
    return api.post("/v1/responses", headers=KEY, json={"model": "demo", "input": "hi", **kwargs})


def record(gw, response):
    return gw.store.inspect(int(response.headers["x-request-id"]))


def test_socks5_proxy_carries_upstream_request(tmp_path):
    async def run():
        completed = asyncio.get_running_loop().create_future()
        body = json.dumps({"data": [{"id": "native-demo"}]}).encode()

        async def proxy(reader, writer):
            try:
                version, methods = await reader.readexactly(2)
                assert version == 5 and 0 in await reader.readexactly(methods)
                writer.write(b"\x05\x00")
                await writer.drain()
                assert await reader.readexactly(4) == b"\x05\x01\x00\x03"
                size = (await reader.readexactly(1))[0]
                assert await reader.readexactly(size) == b"upstream.test"
                assert int.from_bytes(await reader.readexactly(2), "big") == 80
                writer.write(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x00")
                await writer.drain()
                request = await reader.readuntil(b"\r\n\r\n")
                assert request.startswith(b"GET /v1/models HTTP/1.1\r\n")
                assert b"authorization: bearer provider-secret\r\n" in request.lower()
                writer.write(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: "
                             + str(len(body)).encode() + b"\r\n\r\n" + body)
                await writer.drain()
                completed.set_result(None)
            except Exception as exc:
                completed.set_exception(exc)
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(proxy, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            cfg = config()
            cfg["proxies"] = {"local": f"socks5://127.0.0.1:{port}"}
            cfg["connections"]["native"]["base_url"] = "http://upstream.test/v1"
            path = tmp_path / "config.json"
            path.write_text(json.dumps(cfg))
            gw = Gateway(path, tmp_path / "logs.sqlite")
            account, = provision(gw, "native", {"label": "Provider", "key": "provider-secret", "proxy": "local"})
            async with gw.lifespan(gw.app), asyncio.timeout(3):
                request = asyncio.create_task(gw.fetch_catalog(gw.config, "native"))
                response, _ = await asyncio.gather(request, completed)
                assert response == {"native-demo": {}}
    asyncio.run(run())


def test_auth_routes_native(service):
    async def run():
        cfg = config()
        def handler(req):
            assert req.url.path == "/v1/responses"
            assert req.headers["authorization"] == "Bearer fake-provider"
            assert json.loads(req.content) == {"model": "native-demo", "input": "hi", "stream": False, "temperature": 0.3}
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            provision(gw, "native", {"label": "Test provider", "key": "fake-provider"})
            assert (await api.get("/v1/models")).status_code == 401
            assert (await api.post("/v1/responses", json={})).status_code == 401
            assert (await api.post("/v1/chat/completions", headers=KEY)).status_code == 404
            assert {m["id"] for m in (await api.get("/v1/models", headers=KEY)).json()["data"]} == {"demo", "demo-auto"}
            bad = await post(api, previous_response_id="not-supported")
            assert bad.status_code == 400 and not record(gw, bad)["attempts"]
            response = await post(api, temperature=0.3)
            assert response.json() == record(gw, response)["attempts"][0]["raw"] == NATIVE
    asyncio.run(run())


def test_public_model_limits_use_known_values_shared_by_all_targets(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["models"]["native-demo"].update(
            context_limit=100_000, input_limit=90_000, output_limit=10_000)
        cfg["connections"]["compatible"]["models"]["chat-demo"].update(
            context_limit=200_000, output_limit=5_000)
        cfg["routes"]["single"] = {"targets": [cfg["routes"]["demo"]["targets"][0]]}
        async with service(lambda _: pytest.fail("Model listing must not call upstream"), cfg) as (_, api):
            result = await api.get("/v1/models", headers=KEY)
            assert result.status_code == 200
            rows = {entry["id"]: entry for entry in result.json()["data"]}
            assert rows["single"]["limit"] == {"context": 100_000, "input": 90_000, "output": 10_000}
            assert rows["demo"]["limit"] == {"context": 100_000, "output": 5_000}
            assert all(entry["owned_by"] == "gateway" for entry in rows.values())
    asyncio.run(run())


@pytest.mark.parametrize("on_demand", [False, True])
def test_direct_connection_model_resolution(service, on_demand):
    async def run():
        cfg = config()
        cfg["on_demand_routes"] = on_demand
        cfg["connections"]["native"]["models"].update({"vendor/model": {}, "unknown/model": {}})
        cfg["connections"]["compatible"]["models"]["native/missing"] = {}
        cfg["routes"]["native/alias"] = cfg["routes"]["demo"]
        seen = []

        def handler(req):
            assert req.url.port == 9001
            seen.append(json.loads(req.content)["model"])
            return httpx.Response(200, json=NATIVE)

        async with service(handler, cfg) as (gw, api):
            original = gw.path.read_bytes()
            direct = await post(api, model="native/vendor/model")
            assert direct.status_code == 200
            assert record(gw, direct)["request"]["route"] == "native/vendor/model"
            assert (await post(api, model="native/alias")).status_code == 200
            missing = await post(api, model="native/missing")
            assert missing.status_code == 404 and not record(gw, missing)["attempts"]
            assert seen == ["vendor/model", "native-demo"]
            assert gw.path.read_bytes() == original
            models = (await api.get("/v1/models", headers=KEY)).json()["data"]
            assert {model["id"] for model in models} == set(cfg["routes"])
            response = await post(api, model="unknown/model")
            assert response.status_code == (200 if on_demand else 404)
            assert ("unknown/model" in gw.config.spec.routes) == on_demand
    asyncio.run(run())


def test_429_fallback_forced_chat_sse_with_tools_and_usage(service):
    async def run():
        def handler(req):
            assert "authorization" not in req.headers
            if req.url.path.endswith("/responses"):
                return httpx.Response(429, json={"error": {"message": "busy"}}, headers={"Retry-After": "2"})
            sent = json.loads(req.content)
            assert sent["stream"] and sent["max_completion_tokens"] == 50 and sent["reasoning_effort"] == "max"
            assert "temperature" not in sent and sent["tools"][0]["function"]["name"] == "lookup"
            data = (chunk({"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": "lookup", "arguments": '{"a":'}}]})
                    + chunk({"tool_calls": [{"index": 0, "function": {"arguments": '1}'}}]}, "tool_calls")
                    + event({"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}})
                    + b"data: [DONE]\r\n\r\n")
            return sse(*(data[i:i+7] for i in range(0, len(data), 7)))
        async with service(handler) as (gw, api):
            out = await post(api, max_output_tokens=50, reasoning={"effort": "max"}, tools=[{"type": "function", "name": "lookup"}])
            assert out.status_code == 200, out.text
            assert out.json()["output"][0]["arguments"] == '{"a":1}' and out.json()["usage"]["total_tokens"] == 7
            log = record(gw, out)
            one, two = log["attempts"]
            assert one["status"] == 429 and one["charged"] == 1
            assert two["raw"]["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"] == '{"a":1}'
            assert two["projected"] == out.json() and "messages" in two["sent"] and "input" in log["request"]["body"]
    asyncio.run(run())


def test_strict_projection_and_upstream_422(service):
    async def run():
        cfg = config()
        targets = cfg["routes"]["demo"]["targets"]
        targets.reverse()
        cfg["routes"]["demo"]["target_retry"] = 2
        calls = []
        def handler(req):
            calls.append(req.url.path)
            return httpx.Response(422, json={"error": {"message": "bad parameter"}})
        async with service(handler, cfg) as (gw, api):
            for opts in ({"reasoning": {"summary": "auto"}}, {"temperature": True},
                         {"input": [{"type": "function_call_output", "call_id": "unknown", "output": "a"}]}):
                out = await post(api, **opts)
                assert out.status_code == 400 and not record(gw, out)["attempts"]
            assert not calls
            out = await post(api)
            assert out.status_code == 422 and out.json()["error"]["message"] == "Upstream rejected the request"
            assert record(gw, out)["attempts"][0]["raw"] == {"error": {"message": "bad parameter"}}
            assert "bad parameter" not in out.text
            assert calls == ["/v1/chat/completions"]
    asyncio.run(run())


@pytest.mark.parametrize("error_body", [None, {"error": {"type": "invalid_request_error", "message": "Endpoint not found"}}])
def test_upstream_404_falls_back(service, error_body):
    async def run():
        cfg = config()
        cfg["connections"]["compatible"]["force_stream"] = False
        cfg["routes"]["demo"]["target_retry"] = 1

        def handler(req):
            if req.url.path.endswith("/responses"):
                if error_body is None:
                    return httpx.Response(404, text="Not Found")
                return httpx.Response(404, json=error_body)
            return httpx.Response(200, json=CHAT)

        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == 200
            attempts = record(gw, out)["attempts"]
            assert [(a["connection"], a["status"], a["outcome"]) for a in attempts] == [
                ("native", 404, "failure"), ("compatible", 200, "success")]
    asyncio.run(run())


@pytest.mark.parametrize("partial", [False, True])
def test_fallback_stops_at_first_client_event(service, partial):
    async def run():
        calls = []
        def handler(req):
            calls.append(req.url.path)
            if req.url.path.endswith("/chat/completions"):
                return sse(chunk({"content": "backup"}), chunk({}, "stop"), b"data: [DONE]\n\n")
            created = event({"type": "response.created", "sequence_number": 0, "response": NATIVE})
            delta = event({"type": "response.output_text.delta", "sequence_number": 1, "delta": "partial"})
            return sse(created, *([delta] if partial else []), event({"type": "error", "message": "broken"}))
        async with service(handler) as (gw, api):
            out = await post(api, stream=True)
            assert out.status_code == 200
            assert record(gw, out)["attempts"][0]["raw"] == {"error": {"type": "error", "message": "broken"}}
            if partial:
                assert len(calls) == 1 and "event: error" in out.text and "partial" in out.text
            else:
                assert len(calls) == 2 and "backup" in out.text and "event: response.completed" in out.text
    asyncio.run(run())


def test_default_attempt_and_route_timeouts(service):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        del route["route_timeout_s"]
        del route["target_timeout_s"]
        async with service(lambda req: httpx.Response(200, json=NATIVE), cfg) as (gw, api):
            effective = gw.config.spec.routes["demo"]
            assert effective.route_timeout_s == 900
            assert effective.target_timeout_s == 300
            assert (await post(api)).status_code == 200
    asyncio.run(run())


def test_timeouts_budget_and_reload(service):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        route.update(route_timeout_s=0.24, target_timeout_s=0.18, route_retry=0)
        cfg["connections"]["compatible"]["force_stream"] = False
        blocker = asyncio.Event()
        async def handler(req):
            if req.url.path.endswith("/responses"):
                await blocker.wait()
            return httpx.Response(200, json=CHAT)
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == 504 and out.json()["error"]["message"] == "Upstream request timed out"
            log = record(gw, out)
            assert [a["outcome"] for a in log["attempts"]] == ["timeout"]
            assert "budget" in log["request"]["decisions"][-1]["candidates"][1]["skip"]
            route["target_timeout_s"] = 0.06
            gw.routing.throttle.clear()  # Isolate the second budget scenario.
            gw.apply(json.dumps(cfg))
            out = await post(api)
            assert out.status_code == 200
            assert [a["outcome"] for a in record(gw, out)["attempts"]] == ["timeout", "success"]
    asyncio.run(run())


@pytest.mark.parametrize("target_retry,route_retry,sequence,passes", [
    (None, None, [1, 2, 1, 2], [1, 1, 2, 2]),
    (1, 1, [1, 1, 2, 2, 1, 1, 2, 2], [1, 1, 1, 1, 2, 2, 2, 2]),
    (1, 0, [1, 1, 2, 2], [1, 1, 1, 1]),
])
def test_route_retry_passes(service, target_retry, route_retry, sequence, passes):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        cfg["cooldown_s"] = 0.001
        if target_retry is not None:
            route.update(target_retry=target_retry, route_retry=route_retry)
        calls = []
        async def handler(req):
            calls.append(1 if req.url.path.endswith("/responses") else 2)
            if calls[-1] == 1:
                await asyncio.Event().wait()  # Target 1 hits its actual attempt deadline.
            await asyncio.sleep(0.01)  # Let target 1 leave cooldown before another route pass.
            return httpx.Response(503, json={"error": {"message": "upstream unavailable"}})
        route["target_timeout_s"] = 0.05
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == 503 and out.json()["error"]["message"] == "Upstream request failed"
            assert calls == sequence
            log = record(gw, out)
            assert [a["outcome"] for a in log["attempts"]] == ["timeout" if n == 1 else "failure" for n in sequence]
            assert [d["pass"] for d in log["request"]["decisions"] if "attempt" in d] == passes
    asyncio.run(run())


def test_route_retry_stops_when_target_timeout_no_longer_fits(service):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        route.update(route_timeout_s=0.16, target_timeout_s=0.10, target_retry=1, route_retry=1)
        async def handler(req):
            await asyncio.Event().wait()
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == 504 and out.json()["error"]["message"] == "Upstream request timed out"
            log = record(gw, out)
            assert [a["outcome"] for a in log["attempts"]] == ["timeout"]
            assert all("budget" in row["skip"] for row in log["request"]["decisions"][-1]["candidates"])
    asyncio.run(run())


@pytest.mark.parametrize("fallback", [False, True])
def test_invalid_request_headers_with_stalled_body_are_a_timeout(service, fallback):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        route.update(route_retry=0, route_timeout_s=2, target_timeout_s=0.05)
        if fallback:
            cfg["connections"]["compatible"]["force_stream"] = False
        else:
            route["targets"] = route["targets"][:1]
        body = Stream(asyncio.Event())
        def handler(req):
            if req.url.path.endswith("/responses"):
                return httpx.Response(400, stream=body)
            return httpx.Response(200, json=CHAT)
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == (200 if fallback else 504)
            assert body.closed
            attempts = record(gw, out)["attempts"]
            assert [a["outcome"] for a in attempts] == (["timeout", "success"] if fallback else ["timeout"])
            assert attempts[0]["status"] == 400  # Headers received; the body never completed.
            assert gw.store.stats("native", "native-demo")[1:] == (0, 1)
    asyncio.run(run())


def test_capacity_fallback_and_wait(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["concurrency"] = 1
        cfg["connections"]["compatible"]["force_stream"] = False
        entered, release = asyncio.Event(), asyncio.Event()
        async def handler(req):
            if req.url.path.endswith("/responses"):
                entered.set()
                await release.wait()
                return httpx.Response(200, json=NATIVE)
            return httpx.Response(200, json=CHAT)
        async with service(handler, cfg) as (gw, api):
            first = asyncio.create_task(post(api))
            await asyncio.wait_for(entered.wait(), 1)
            out = await post(api)
            assert record(gw, out)["request"]["selected"][0] == "compatible"
            gw.store.toggle("compatible", "", True)
            third = asyncio.create_task(post(api))
            await asyncio.sleep(0.01)
            assert not third.done()
            release.set()
            assert (await first).status_code == (await third).status_code == 200
    asyncio.run(run())


def test_disconnect_closes_upstream_and_logs_cancellation(service):
    async def run():
        blocker = asyncio.Event()
        calls = []
        stream = sse(event({"type": "response.output_text.delta", "sequence_number": 0, "delta": "one"}), blocker)
        upstream_stream = stream.stream
        def handler(req):
            calls.append(req.url.path)
            return stream
        async with service(handler) as (gw, _):
            queue = asyncio.Queue()
            queue.put_nowait({"type": "http.request", "body": b'{"model":"demo","input":"hi","stream":true}'})
            async def send(msg):
                if msg.get("more_body"):
                    queue.put_nowait({"type": "http.disconnect"})
            scope = {"type": "http", "method": "POST", "path": "/v1/responses", "root_path": "", "headers": [
                (b"authorization", b"Bearer fake-client")], "query_string": b"", "scheme": "http"}
            await asyncio.wait_for(gw.app(scope, queue.get, send), 1)
            assert upstream_stream.closed and calls == ["/v1/responses"]
            log = gw.store.inspect(1)
            assert log["request"]["outcome"] == log["attempts"][0]["outcome"] == "cancelled"
            assert log["attempts"][0]["raw"] is None and gw.store.stats("native", "native-demo")[2] == 0
    asyncio.run(run())


def test_shared_quota_restart_and_log_eviction(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["models"]["second"] = {}
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        cfg["routes"]["second"] = {"targets": [{"connection": "native", "model": "second"}]}
        cfg["retain_requests"] = 2
        def handler(req):
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            provision(gw, "native", {"label": "Shared", "key": "shared", "quota": {"requests": 1, "window_s": 86400}})
            cfg = json.loads(gw.config.text)
            assert (await post(api)).status_code == 200
        async with service(handler, cfg) as (gw, api):
            denied = await post(api, model="second")
            assert denied.status_code == 429
            assert denied.json()["error"]["type"] == "rate_limit_error"
            assert not record(gw, denied)["attempts"]
            assert "quota" in record(gw, denied)["request"]["decisions"][0]["candidates"][0]["skip"]
            assert (await post(api, model="not-found")).status_code == 404
            await eventually(lambda: gw.store.inspect(1) is None)
            assert (await post(api, model="second")).status_code == 429
    asyncio.run(run())


def test_ui_validation_controls_and_isolation(service):
    async def run():
        def handler(req):
            return httpx.Response(200, json={"data": [{"id": "native-demo"}]} if req.url.path.endswith("/models") else NATIVE)
        async with service(handler) as (gw, api):
            app = operator_app(gw)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1:8781") as ui:
                assert (await api.get("/config")).status_code == (await ui.get("/v1/models")).status_code == 404
                signed = await ui.post("/api/auth",
                                       json={"action": "setup", "username": "operator", "password": "test-password-long"})
                assert signed.status_code == 200
                assert (await ui.post("/api/test-model", json={"connection": "native", "model": "native-demo"})).status_code == 200
                old = gw.config
                bad = await ui.post("/api/config", json={ "action": "save", "text": "{}"})
                assert bad.status_code == 400 and gw.config is old and gw.path.read_text() == old.text
                cfg = config()
                cfg["routes"]["new-route"] = cfg["routes"].pop("demo")
                assert (await ui.post("/api/config", json={"section": "routes", "values": cfg["routes"]})).status_code == 200
                assert (await post(api)).status_code == 404
                data = { "connection": "native", "model": "native-demo", "action": "disable"}
                assert (await ui.post("/api/action", json=data)).status_code == 200
                assert (await post(api, model="new-route")).status_code != 200
        async with service(handler) as (gw, _):
            assert ("native", "native-demo") in gw.store.disabled()
    asyncio.run(run())


def test_quota_polling_toggle_keeps_settings(service):
    async def run():
        cfg = config()
        sync = {"enabled": False, "path": "/limits", "interval_s": 60}
        cfg["connections"]["native"]["quota_sync"] = sync
        called = asyncio.Event()

        def handler(request):
            assert request.url.path.endswith("/limits")
            called.set()
            return httpx.Response(200, json={"buckets": []})

        async with service(handler, cfg) as (gw, _):
            provision(gw, "native", {"label": "Account", "key": "pool-test"})
            cfg["connections"]["native"]["auth"] = "api_key"
            assert not gw.tasks
            gw.apply(json.dumps(cfg))
            assert not gw.tasks
            sync["enabled"] = True
            gw.apply(json.dumps(cfg))
            await asyncio.wait_for(called.wait(), 2)
            task, = gw.tasks
            sync["enabled"] = False
            gw.apply(json.dumps(cfg))
            await asyncio.gather(task, return_exceptions=True)
            assert task.cancelled()
            assert gw.config.spec.connections["native"].quota_sync.model_dump() == sync

    asyncio.run(run())


def test_provider_cap_expiry_catalog_and_candidate_scores(service, monkeypatch):
    monkeypatch.setattr(gateway_module, "CATALOG_POLL_INTERVAL_S", 0.01)
    async def run():
        cfg = config()
        cfg["connections"]["compatible"]["force_stream"] = False
        conn = cfg["connections"]["native"]
        conn["catalog_polling"] = True
        conn["quota_sync"] = {"path": "/limits", "interval_s": 0.01}
        mode = "ready"
        def handler(req):
            if req.url.path.endswith("/models"):
                if mode == "failed":
                    return httpx.Response(503)
                return httpx.Response(200, json={"data": [] if mode == "removed" else [{"id": "native-demo"}]})
            if req.url.path.endswith("/limits"):
                if mode != "ready":
                    return httpx.Response(503)
                return httpx.Response(200, json={"buckets": [{"remaining": 0, "reset_at": 0.3}]})
            return httpx.Response(200, json=NATIVE if req.url.path.endswith("/responses") else CHAT)
        async def wait_for(predicate):
            async with asyncio.timeout(3):
                while not predicate():
                    await asyncio.sleep(0.005)
        async with service(handler, cfg) as (gw, api):
            account, = provision(gw, "native", {"label": "Account", "key": "pool-test", "quota": {"requests": 100, "window_s": 60}})
            await wait_for(lambda: len(gw.sync_status) == 2)
            mode = "failed"
            await wait_for(lambda: all(not row["ok"] for row in gw.sync_status.values()))
            out = await post(api, model="demo-auto")
            rows = record(gw, out)["request"]["decisions"][0]["candidates"]
            assert rows[0]["skip"] == ["quota"] and "quota" not in rows[0]["metrics"]
            assert gw.store.caps(account.id, "", time.time())[0]["source"] == "endpoint"
            assert "cost" not in rows[1]["components"]
            await wait_for(lambda: not gw.store.caps(account.id, "", time.time()))
            out = await post(api, model="demo-auto")
            rows = record(gw, out)["request"]["decisions"][0]["candidates"]
            assert all(row["score"] is not None for row in rows)
            mode = "removed"
            await wait_for(lambda: gw.routing.catalogs.get("native") == set())
            out = await post(api, model="demo-auto")
            assert "not_in_catalog" in record(gw, out)["request"]["decisions"][0]["candidates"][0]["skip"]
    asyncio.run(run())


def test_native_forced_stream_assembles_terminal_response(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["force_stream"] = True
        def handler(req):
            assert json.loads(req.content)["stream"] is True
            return sse(event({"type": "response.completed", "response": NATIVE}))
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.json() == record(gw, out)["attempts"][0]["raw"] == NATIVE
    asyncio.run(run())


def test_chat_multimodal_tool_result_and_audio_output(service):
    async def run():
        cfg = config()
        cfg["connections"]["compatible"]["force_stream"] = False
        cfg["routes"]["demo"]["targets"] = [{"connection": "compatible", "model": "chat-demo"}]
        def handler(req):
            sent = json.loads(req.content)
            user, assistant, tool = sent["messages"]
            assert user["content"][0] == {"type": "image_url", "image_url": {"url": "data:image/png;base64,YWJj"}}
            assert user["content"][1]["input_audio"]["data"] == "YWJj"
            assert assistant["tool_calls"][0]["id"] == tool["tool_call_id"] == "call_1"
            assert sent["audio"] == {"voice": "alloy", "format": "wav"}
            return httpx.Response(200, json={"choices": [{"message": {"audio": {"data": "YWJj", "transcript": "hello"}},
                                                          "finish_reason": "stop"}]})
        async with service(handler, cfg) as (_, api):
            out = await post(api, audio={"voice": "alloy", "format": "wav"}, modalities=["audio"], input=[
                {"role": "user", "content": [{"type": "input_image", "image_url": "data:image/png;base64,YWJj"},
                 {"type": "input_audio", "input_audio": {"data": "YWJj", "format": "wav"}}]},
                {"type": "function_call", "name": "lookup", "arguments": "{}", "call_id": "call_1"},
                {"type": "function_call_output", "call_id": "call_1", "output": "ok"}])
            assert out.status_code == 200, out.text
            assert out.json()["output"][0]["content"][0]["audio"]["data"] == "YWJj"
    asyncio.run(run())


async def eventually(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(0.001)


def test_capacity_wake_and_disconnect_same_turn(service, monkeypatch):
    async def run():
        calls = []
        def handler(req):
            calls.append(req.url.path)
            return httpx.Response(200, json=NATIVE)
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        async with service(handler, cfg) as (gw, _):
            await eventually(lambda: not gw.retention_due.is_set())
            key = ("native", "")
            gw.routing.busy[key] = cfg["connections"]["native"]["concurrency"]
            entered = asyncio.Event()
            wait = gw.changed.wait
            async def marked_wait():
                entered.set()
                await wait()
            monkeypatch.setattr(gw.changed, "wait", marked_wait)
            queue = asyncio.Queue()
            queue.put_nowait({"type": "http.request", "body": b'{"model":"demo","input":"hi"}'})
            async def send(msg):
                pytest.fail("sent a response after disconnect")
            scope = {"type": "http", "method": "POST", "path": "/v1/responses", "root_path": "", "headers": [
                (b"authorization", b"Bearer fake-client")], "query_string": b"", "scheme": "http"}
            req = asyncio.create_task(gw.app(scope, queue.get, send))
            async with asyncio.timeout(2):
                await entered.wait()
                gw.routing.busy[key] = 0
                gw.notify()  # Wake the route before making the disconnect readable.
                queue.put_nowait({"type": "http.disconnect"})
                await req
            assert not calls
            log = gw.store.inspect(1)
            assert log["request"]["status"] == 499 and not log["attempts"]
    asyncio.run(run())


def test_save_survives_retention_failure_and_preserves_request_snapshot(service, monkeypatch):
    async def run():
        entered, release = asyncio.Event(), asyncio.Event()
        requests = []
        async def handler(req):
            requests.append(req.url.host)
            entered.set()
            await release.wait()
            if len(requests) == 1:
                return httpx.Response(503)
            return httpx.Response(200, json=NATIVE if req.url.path.endswith("/responses") else CHAT)
        before = config()
        before["connections"]["compatible"]["force_stream"] = False
        async with service(handler, before) as (gw, api):
            task = asyncio.create_task(post(api))
            async with asyncio.timeout(2):
                await entered.wait()
            failure = asyncio.Event()
            def evict(*args):
                failure.set()
                raise sqlite3.OperationalError("simulated eviction failure")
            monkeypatch.setattr(gw.store, "evict", evict)
            cfg = config()
            cfg["connections"]["native"]["base_url"] = "http://new.test/v1"
            cfg["connections"]["compatible"]["base_url"] = "http://new-fallback.test/v1"
            text = json.dumps(cfg)
            gw.apply(text)
            assert gw.path.read_text() == gw.config.text == text
            async with asyncio.timeout(2):
                await failure.wait()
            release.set()
            previous = await task
            assert previous.status_code == 200
            assert record(gw, previous)["request"]["selected"] == ["compatible", "chat-demo"]
            gw.routing.throttle.clear()  # Isolate the config-snapshot assertion from cooldown.
            assert (await post(api)).status_code == 200
            assert requests == ["127.0.0.1", "127.0.0.1", "new.test"]
    asyncio.run(run())


def test_poll_keeps_two_windows_after_earlier_submission(service):
    async def run():
        entered, poll_entered, charge, poll_reply = (asyncio.Event() for _ in range(4))
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        async def handler(req):
            if req.method == "GET":
                poll_entered.set()
                await poll_reply.wait()
                return httpx.Response(200, json={"buckets": [
                    {"bucket_id": "hour", "remaining": 1, "reset_at": 3600},
                    {"bucket_id": "month", "remaining": 9, "reset_at": 86400}]})
            entered.set()
            await charge.wait()
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            account, = provision(gw, "native", {"label": "Account", "key": "pool-test", "quota": {"requests": 100, "window_s": 3600}})
            cfg["connections"]["native"]["auth"] = "api_key"
            attempt = asyncio.create_task(post(api))
            async with asyncio.timeout(2):
                await entered.wait()
                cfg["retain_requests"] = 1
                cfg["connections"]["native"]["quota_sync"] = {"path": "/limits"}
                gw.apply(json.dumps(cfg))
                await poll_entered.wait()
                observed = min(gw.quota_polls.values())
                charge.set()
                first = await attempt
                row = record(gw, first)["attempts"][0]
                assert row["started"] <= row["charged_at"] < observed
                assert (await post(api, model="unknown")).status_code == 404
                await eventually(lambda: not gw.retention_due.is_set())
                assert record(gw, first) is None  # Durable quota survives request-log eviction.
                poll_reply.set()
                await eventually(lambda: gw.sync_status.get(("native", "quota", account.id), {}).get("ok"))
                caps = gw.store.caps(account.id, "", time.time())
                by_id = {row["bucket_id"]: row for row in caps}
                assert {k: v["remaining"] for k, v in by_id.items()} == {"hour": 1, "month": 9}
                assert [x["bucket_id"] for x in gw.store.caps(account.id, "", by_id["hour"]["reset"])] == ["month"]
                assert (await post(api)).status_code == 200
                assert record(gw, first) is None
    asyncio.run(run())


@pytest.mark.parametrize("backup", [False, True])
def test_429_lock_is_shared_across_models_only_for_the_credential(service, backup):
    async def run():
        cfg = config()
        conn = cfg["connections"]["native"]
        conn["models"]["second"] = {}
        targets = cfg["routes"]["demo"]["targets"]
        cfg["routes"]["demo"]["target_retry"] = 1
        targets[1] = {**targets[0], "model": "second"}
        calls = []
        def handler(req):
            calls.append(json.loads(req.content)["model"])
            if len(calls) == 1:
                return httpx.Response(429, headers={"Retry-After": "30"})
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            first, *others = provision(gw, "native", {"label": "Primary", "key": "one"}, *(
                [{"label": "Backup", "key": "two"}] if backup else []))
            out = await post(api)
            assert out.status_code == (200 if backup else 429)
            assert calls == (["native-demo", "native-demo"] if backup else ["native-demo"])
            assert 29 < gw.routing.credential_throttle[first.id][1] - time.time() <= 30
            assert not gw.routing.throttle
            second = await post(api, model="second")
            assert second.status_code == (200 if backup else 503)
            assert [a["credential_id"] for a in record(gw, second)["attempts"]] == [a.id for a in others]
    asyncio.run(run())


def test_catalog_reconciles_models_and_prunes_routes(service, monkeypatch):
    monkeypatch.setattr(gateway_module, "CATALOG_POLL_INTERVAL_S", 0.02)
    async def run():
        cfg = config()
        conn = cfg["connections"]["native"]
        conn["catalog_polling"] = True
        conn["models"]["imported"] = {"catalog_managed": True, "concurrency": 3}
        target = {"connection": "native", "model": "imported"}
        cfg["routes"]["imported"] = {"targets": [target]}
        cfg["routes"]["demo"]["targets"].append(target)
        mode = "ready"

        def handler(req):
            assert req.url.path.endswith("/models")
            if mode == "failed":
                return httpx.Response(503)
            if mode == "partial":
                return httpx.Response(200, json={"data": [], "has_more": True})
            ids = ["imported", "discovered", "__proto__"] if mode == "ready" else []
            return httpx.Response(200, json={"data": [{"id": model} for model in ids]})

        async with service(handler, cfg) as (gw, _):
            models = lambda: gw.config.spec.connections["native"].models
            sync = lambda: gw.sync_status.get(("native", "catalog"), {})
            await eventually(lambda: sync().get("ok"))
            assert models()["discovered"].catalog_managed
            assert models()["imported"].concurrency == 3
            assert not models()["native-demo"].catalog_managed and "__proto__" not in models()
            assert "discovered" not in gw.config.spec.routes
            before = gw.config
            poll, = gw.tasks
            for rejected in ("failed", "partial"):
                last = sync()["at"]
                mode = rejected
                await eventually(lambda: sync().get("at", 0) > last and not sync()["ok"])
                assert gw.config is before
            mode = "removed"
            await eventually(lambda: set(models()) == {"native-demo"})
            assert gw.tasks == [poll] and not poll.done()
            assert "imported" not in gw.config.spec.routes
            assert [t.model for t in gw.config.spec.routes["demo"].targets] == ["native-demo", "chat-demo"]
            assert json.loads(gw.path.read_text()) == json.loads(gw.config.text)

    asyncio.run(run())


def test_catalog_survives_unrelated_reload_and_invalidates_on_identity_change(service):
    async def run():
        cfg = config()
        conn = cfg["connections"]["native"]
        conn["catalog_polling"] = True
        failed = False
        def handler(req):
            assert req.url.path.endswith("/models")
            return httpx.Response(503) if failed else httpx.Response(200, json={"data": []})
        async with service(handler, cfg) as (gw, _):
            await eventually(lambda: gw.routing.catalogs.get("native") == set())
            failed = True
            conn["concurrency"] = 3
            gw.apply(json.dumps(cfg))
            await eventually(lambda: ("native", "catalog") in gw.sync_status)
            assert gw.routing.catalogs["native"] == set()
            conn["base_url"] = "http://changed.test/v1"
            gw.apply(json.dumps(cfg))
            assert "native" not in gw.routing.catalogs
            failed = False
            await eventually(lambda: gw.routing.catalogs.get("native") == set())
            conn["catalog_polling"] = False
            gw.apply(json.dumps(cfg))
            assert "native" not in gw.routing.catalogs
    asyncio.run(run())


def test_cooldown_grows_across_expiry_and_caps_provider_delay(service, monkeypatch):
    async def run():
        async with service(lambda req: httpx.Response(200, json=NATIVE)) as (gw, _):
            scope = ("native", "native-demo")
            clock = 100.0
            monkeypatch.setattr("estuary_gateway.state.time.time", lambda: clock)
            spec = gw.config.spec
            assert (spec.cooldown_s, spec.max_cooldown_s) == (2, 3600)
            for n, expected in enumerate((2, 4, 8, 3600, 32), 1):
                gw.routing.failure(scope, spec, delay=7200 if n == 4 else None)
                assert gw.routing.throttle[scope] == (n, clock + expected)
                clock += expected + 1
            for _ in range(15):
                gw.routing.failure(scope, spec)
            assert gw.routing.cooldown_until(scope) == clock + 3600
    asyncio.run(run())


def test_target_retry_skips_cooldown_that_does_not_fit_budget(service):
    async def run():
        cfg = config()
        cfg["cooldown_s"] = 5
        route = cfg["routes"]["demo"]
        route.update(target_retry=1, route_retry=0, route_timeout_s=6, target_timeout_s=2)
        cfg["connections"]["compatible"]["force_stream"] = False
        def handler(req):
            if req.url.path.endswith("/responses"):
                return httpx.Response(503)
            return httpx.Response(200, json=CHAT)
        async with service(handler, cfg) as (gw, api):
            async with asyncio.timeout(2):
                out = await post(api)
            assert out.status_code == 200
            assert [a["connection"] for a in record(gw, out)["attempts"]] == ["native", "compatible"]
    asyncio.run(run())


def test_auto_waits_for_target_retry_before_rescoring(service):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo-auto"]
        route["weights"] = {"latency": 0, "success": 1}
        route["route_timeout_s"] = 40
        route["target_retry"] = 1
        cfg["cooldown_s"] = 0.02
        calls = []
        times = []
        def handler(req):
            calls.append(req.url.path)
            times.append(time.monotonic())
            return httpx.Response(503) if len(calls) == 1 else httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            out = await post(api, model="demo-auto")
            assert out.status_code == 200
            assert calls == ["/v1/responses", "/v1/responses"]
            assert times[1] - times[0] >= 0.02
            assert record(gw, out)["request"]["decisions"][-1]["reason"] == "retry"
    asyncio.run(run())


def test_cli_serves_both_apis_and_drains_before_closing_state(tmp_path, monkeypatch):
    async def run():
        path = tmp_path / "config.json"
        path.write_text(json.dumps(config()))
        listener = object()
        def bind(host, port):
            assert (host, port) == ("127.0.0.1", 8781)
            return nullcontext(listener)
        monkeypatch.setattr(cli, "bind", bind)
        loop = asyncio.get_running_loop()
        signals = {}
        finishing, release = asyncio.Event(), asyncio.Event()
        monkeypatch.setattr(loop, "add_signal_handler", lambda sig, cb: signals.update({sig: cb}))
        monkeypatch.setattr(loop, "remove_signal_handler", signals.pop)
        gateway = Gateway(path, tmp_path / "db.sqlite")
        monkeypatch.setattr(cli, "Gateway", lambda *_: gateway)

        class Server:
            def __init__(self, cfg):
                assert cfg.lifespan == "off"
                self.app = cfg.app
                self.server_state = SimpleNamespace(tasks=set())
                self.should_exit = False

            async def serve(self, *, sockets):
                assert sockets == [listener]
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=self.app),
                                             base_url="http://127.0.0.1:8781") as client:
                    assert (await client.get("/")).status_code == 200
                    assert (await client.get("/api/dashboard")).status_code == 401
                    assert (await client.get("/v1/models")).status_code == 401
                    assert (await client.get("/v1/unknown")).status_code == 404
                    _, token = gateway.credentials.create_client("test")
                    headers = {"Authorization": f"Bearer {token}"}
                    assert (await client.get("/v1/models", headers=headers)).status_code == 200
                    assert (await client.get("/api/dashboard", headers=headers)).status_code == 401

                async def finish_request():
                    finishing.set()
                    await release.wait()
                    assert gateway.store.db.execute("SELECT 1").fetchone()[0] == 1

                self.server_state.tasks.add(asyncio.create_task(finish_request()))
                signals[cli.signal.SIGTERM]()
                assert self.should_exit

        monkeypatch.setattr(cli, "Server", Server)
        args = SimpleNamespace(host="127.0.0.1", port=8781, config=path, database=tmp_path / "db.sqlite")
        async with asyncio.timeout(2):
            task = asyncio.create_task(cli.run(args))
            await finishing.wait()
            assert not task.done()
            release.set()
            await task
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            gateway.store.db.execute("SELECT 1")
    asyncio.run(run())


def test_older_waiter_gets_shared_capacity_before_new_arrival(service, monkeypatch):
    async def run():
        cfg = config()
        cfg["connections"]["compatible"]["force_stream"] = False
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        cfg["routes"]["shared"] = cfg["routes"]["demo"]
        cfg["routes"]["independent"] = {"targets": [{"connection": "compatible", "model": "chat-demo"}]}
        cfg["connections"]["native"]["concurrency"] = 1
        calls = []

        def handler(req):
            if req.url.path.endswith("/responses"):
                calls.append(json.loads(req.content)["input"])
                return httpx.Response(200, json=NATIVE)
            calls.append("independent")
            return httpx.Response(200, json=CHAT)

        async with service(handler, cfg) as (gw, api):
            await eventually(lambda: not gw.retention_due.is_set())
            key = ("native", "")
            gw.routing.busy[key] = 1
            resume = asyncio.Event()
            wait = gw.changed.wait

            async def delay_oldest():
                await wait()
                await resume.wait()

            monkeypatch.setattr(gw.changed, "wait", delay_oldest)
            async with asyncio.timeout(2):
                oldest = asyncio.create_task(post(api, input="oldest"))
                await eventually(lambda: len(gw.waiters) == 1)
                gw.routing.busy[key] = 0
                gw.notify()
                newer = asyncio.create_task(post(api, model="shared", input="newer"))
                try:
                    await eventually(lambda: len(gw.waiters) == 2)
                    assert (await post(api, model="independent")).status_code == 200
                    assert calls == ["independent"]
                finally:
                    resume.set()
                first, second = await asyncio.gather(oldest, newer)
                assert first.status_code == second.status_code == 200
                assert calls == ["independent", "oldest", "newer"]
                assert not gw.waiters
    asyncio.run(run())


def test_capacity_wait_takes_available_fallback_without_waiting_for_priority(service, monkeypatch):
    async def run():
        cfg = config()
        cfg["connections"]["compatible"]["force_stream"] = False
        def handler(req):
            assert req.url.path == "/v1/chat/completions"
            return httpx.Response(200, json=CHAT)
        async with service(handler, cfg) as (gw, api):
            await eventually(lambda: not gw.retention_due.is_set())
            for name, conn in cfg["connections"].items():
                gw.routing.busy[name, ""] = conn["concurrency"]
            entered = asyncio.Event()
            wait = gw.changed.wait
            async def marked_wait():
                entered.set()
                await wait()
            monkeypatch.setattr(gw.changed, "wait", marked_wait)
            async with asyncio.timeout(2):
                request = asyncio.create_task(post(api))
                await entered.wait()
                gw.routing.busy["compatible", ""] = 0
                gw.notify()
                out = await request
            assert out.status_code == 200
            assert record(gw, out)["request"]["selected"] == ["compatible", "chat-demo"]
    asyncio.run(run())


@pytest.mark.parametrize("selection, expected", [("priority", [0, 0, 0]), ("round-robin", [0, 1, 0])])
@pytest.mark.parametrize("name", ["native", "compatible"])
def test_transport_credential_selection_across_calls(service, name, selection, expected):
    async def run():
        cfg = config()
        target = next(t for t in cfg["routes"]["demo"]["targets"] if t["connection"] == name)
        cfg["routes"]["demo"]["targets"] = [target]
        cfg["connections"][name]["force_stream"] = False
        cfg["connections"][name]["credential_selection"] = selection
        calls = []
        def handler(req):
            calls.append(req.headers.get("authorization"))
            return httpx.Response(200, json=NATIVE if name == "native" else CHAT)
        async with service(handler, cfg) as (gw, api):
            empty = await post(api)
            assert empty.status_code == 200 and calls == [None]
            assert record(gw, empty)["attempts"][0]["credential_id"] is None
            calls.clear()
            accounts = provision(gw, name, {"label": "One", "key": "one"}, {"label": "Two", "key": "two"})
            for index in expected:
                out = await post(api)
                assert out.status_code == 200
                assert record(gw, out)["attempts"][0]["credential_id"] == accounts[index].id
            assert calls == ["Bearer " + accounts[index].secret for index in expected]
    asyncio.run(run())


def test_empty_pool_never_falls_back_to_anonymous(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["auth"] = "api_key"
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        def handler(req):
            pytest.fail("empty API-key pool must not send a request")
        async with service(handler, cfg) as (gw, api):
            out = await post(api)
            assert out.status_code == 503
            logged = record(gw, out)
            assert logged["attempts"] == []
            assert logged["request"]["decisions"][0]["candidates"][0]["skip"] == ["no_credentials"]
    asyncio.run(run())


def test_route_revisit_has_fresh_tried_set(service):
    async def run():
        cfg = config()
        route = cfg["routes"]["demo"]
        route["targets"] = route["targets"][:1]
        calls = []
        def handler(req):
            calls.append(req.headers["authorization"])
            return httpx.Response(429, headers={"Retry-After": "0"}) if len(calls) < 3 else httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one"}, {"label": "Two", "key": "two"})
            out = await post(api)
            assert out.status_code == 200
            log = record(gw, out)
            assert [a["credential_id"] for a in log["attempts"]] == [one.id, two.id, one.id]
            assert [d["pass"] for d in log["request"]["decisions"] if "attempt" in d] == [1, 2]
    asyncio.run(run())


def test_provider_blocked_credential_fails_over_without_attempt(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        calls = []

        def handler(req):
            calls.append(req.headers["authorization"])
            return httpx.Response(200, json=NATIVE)

        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one"},
                                  {"label": "Two", "key": "two"})
            gw.store.observe_blocked(one.id, time.time() + 60, time.time())
            out = await post(api)
            assert out.status_code == 200
            assert calls == ["Bearer two"]
            assert [attempt["credential_id"] for attempt in record(gw, out)["attempts"]] == [two.id]
            assert gw.routing.credential_skip(gw.config, ("native", "native-demo"), time.time())[0] == []
            assert next(reason for account, _, reason in gw.routing.credential_options(
                gw.config, ("native", "native-demo"), time.time()) if account.id == one.id) == "provider_blocked"
    asyncio.run(run())

def test_invalid_provider_health_fails_over_and_natural_reset_recovers(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        calls = []

        def handler(req):
            calls.append(req.headers["authorization"])
            return httpx.Response(200, json=NATIVE)

        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one"},
                                  {"label": "Two", "key": "two"})
            gw.store.observe_health(one.id, "invalid", time.time())
            out = await post(api)
            assert out.status_code == 200 and calls == ["Bearer two"]

            gw.store.recover_provider(one.id, time.time())
            calls.clear()
            out = await post(api)
            assert out.status_code == 200 and calls == ["Bearer one"]

            gw.store.observe_blocked(one.id, time.time() + 0.05, time.time())
            await asyncio.sleep(0.06)
            calls.clear()
            out = await post(api)
            assert out.status_code == 200 and calls == ["Bearer one"]
    asyncio.run(run())

def test_credential_failover_uses_same_deadline(service, monkeypatch):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        def handler(req):
            if req.headers["authorization"] == "Bearer one":
                return httpx.Response(429)
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one"}, {"label": "Two", "key": "two"})
            deadlines = []
            attempt = gw.attempt
            async def capture(*args, **kwargs):
                deadlines.append(kwargs["deadline"])
                return await attempt(*args, **kwargs)
            monkeypatch.setattr(gw, "attempt", capture)
            out = await post(api)
            assert out.status_code == 200
            assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
            assert 1 < gw.routing.credential_throttle[one.id][1] - time.time() <= 2
            assert [a["credential_id"] for a in record(gw, out)["attempts"]] == [one.id, two.id]
    asyncio.run(run())


def test_429_locks_on_headers_even_if_body_stalls(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        cfg["routes"]["demo"]["target_timeout_s"] = 0.15
        cfg["routes"]["demo"]["route_retry"] = 0
        body = Stream(asyncio.Event())
        calls = []
        def handler(req):
            key = req.headers["authorization"]
            calls.append(key)
            if key == "Bearer one":
                return httpx.Response(429, stream=body, headers={"Retry-After": "60"})
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one"}, {"label": "Two", "key": "two"})
            out = await post(api)
            assert out.status_code == 200 and body.closed
            assert one.id in gw.routing.credential_throttle
            assert [a["credential_id"] for a in record(gw, out)["attempts"]] == [one.id, two.id]
            assert (await post(api)).status_code == 200
            assert calls == ["Bearer one", "Bearer two", "Bearer two"]
    asyncio.run(run())


def test_submitted_credential_quota_is_charged_before_headers(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        entered, release = asyncio.Event(), asyncio.Event()
        async def handler(req):
            key = req.headers["authorization"]
            if key == "Bearer one" and not entered.is_set():
                entered.set()
                await release.wait()
                raise httpx.ReadError("no headers")
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            one, two = provision(gw, "native", {"label": "One", "key": "one", "quota": {"requests": 1, "window_s": 3600}},
                                 {"label": "Two", "key": "two"})
            task = asyncio.create_task(post(api))
            async with asyncio.timeout(2):
                await entered.wait()
                out = await post(api)
                assert record(gw, out)["attempts"][0]["credential_id"] == two.id
                release.set()
                failed = await task
            assert record(gw, failed)["attempts"][0]["charged"]
            assert gw.routing.quota(one.id, "", one.quota, time.time())["available"] == 0
    asyncio.run(run())


def test_credential_header_caps_and_quota_polls_are_independent(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["quota_sync"] = {"path": "/limits"}
        cfg["connections"]["native"]["models"]["other"] = {}
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        polls = []
        def handler(req):
            key = req.headers["authorization"]
            if req.method == "GET":
                polls.append(key)
                return httpx.Response(200, json={"buckets": [{"remaining": 8 if key == "Bearer one" else 4},
                                                              {"model": "other", "remaining": 0}]})
            return httpx.Response(200, json=NATIVE, headers={"x-ratelimit-remaining-requests": "0"})
        async with service(handler, cfg) as (gw, api):
            quota = {"requests": 10, "window_s": 3600}
            one, two = provision(gw, "native",
                                 {"label": "One", "key": "one", "quota": quota,
                                  "model_quotas": {"native-demo": {**quota, "response_headers": True}}},
                                 {"label": "Two", "key": "two", "quota": quota})
            await eventually(lambda: len(gw.sync_status) == 2)
            assert sorted(polls) == ["Bearer one", "Bearer two"]
            first, second, other = await post(api), await post(api), await post(api, model="other")
            for response, account in ((first, one), (second, two), (other, one)):
                assert response.status_code == 200
                assert record(gw, response)["attempts"][0]["credential_id"] == account.id
            now = time.time()
            assert gw.store.caps(one.id, "", now)[0]["remaining"] == 6
            assert gw.store.caps(two.id, "", now)[0]["remaining"] == 3
            assert gw.store.caps(one.id, "native-demo", now)[0]["remaining"] == 0
            assert gw.store.caps(two.id, "native-demo", now) == []
    asyncio.run(run())


def test_credential_failover_uses_request_snapshot_after_replacement(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []
        async def handler(req):
            key = req.headers["authorization"]
            calls.append(key)
            if key == "Bearer one":
                entered.set()
                await release.wait()
                return httpx.Response(429)
            return httpx.Response(200, json=NATIVE)
        async with service(handler, cfg) as (gw, api):
            _, two = provision(gw, "native", {"label": "One", "key": "one"}, {"label": "Two", "key": "two"})
            first = asyncio.create_task(post(api))
            async with asyncio.timeout(2):
                await entered.wait()
                provision(gw, "native", {**two.public(), "key": "updated"})
                fresh = await post(api)
                release.set()
                original = await first
            assert fresh.status_code == original.status_code == 200
            assert calls == ["Bearer one", "Bearer updated", "Bearer two"]
            assert record(gw, fresh)["attempts"][0]["credential_id"] == record(gw, original)["attempts"][1]["credential_id"] == two.id
    asyncio.run(run())


def test_rolling_limits_are_simultaneous_scoped_and_independent(service):
    async def run():
        cfg = config()
        cfg["connections"]["native"]["models"]["second"] = {}
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        cfg["routes"]["second"] = {"targets": [{"connection": "native", "model": "second"}]}
        entered, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def handler(req):
            calls.append(json.loads(req.content)["model"])
            entered.set()
            await release.wait()
            return httpx.Response(200, json=NATIVE)

        async with service(handler, cfg) as (gw, api):
            account, = provision(gw, "native", {
                "label": "Scoped", "key": "scoped",
                "quota": {"requests": 20, "window_s": 60},
                "rolling_limits": [{"requests": 10, "window_s": 60}, {"requests": 500, "window_s": 86400}],
                "model_rolling_limits": {"native-demo": [{"requests": 1, "window_s": 60}]},
            })
            first = asyncio.create_task(post(api))
            await asyncio.wait_for(entered.wait(), 1)
            # The in-flight submission already consumes the model rolling allowance.
            denied = await post(api)
            assert denied.status_code == 429 and not record(gw, denied)["attempts"]
            assert "quota" in record(gw, denied)["request"]["decisions"][0]["candidates"][0]["skip"]
            release.set()
            assert (await first).status_code == 200
            assert gw.routing.rolling(account.id, "native-demo", account.model_rolling_limits["native-demo"][0],
                                      time.time())["available"] == 0
            assert gw.store.db.execute("SELECT count(*) FROM rolling_usage WHERE attempt_id=1").fetchone()[0] == 2
            rows = gw.store.db.execute("""SELECT model, expires-charged_at FROM rolling_usage
                                          WHERE attempt_id=1 ORDER BY model""").fetchall()
            assert [tuple(row) for row in rows] == [("", 86400.0), ("native-demo", 60.0)]
            # Another model has no model rule. Both account rules still admit nine more requests,
            # so 10/min and 500/day are enforced simultaneously rather than replacing one another.
            for _ in range(9):
                assert (await post(api, model="second")).status_code == 200
            exhausted = await post(api, model="second")
            assert exhausted.status_code == 429
            now = time.time()
            minute, day = (gw.routing.rolling(account.id, "", limit, now)
                           for limit in account.rolling_limits)
            assert (minute["used"], minute["available"]) == (10, 0)
            assert (day["used"], day["available"]) == (10, 490)
            assert minute["next_release"] < day["next_release"]
            assert gw.routing.quota(account.id, "", account.quota, now)["available"] == 10
            assert calls == ["native-demo"] + ["second"] * 9
    asyncio.run(run())

def test_rolling_limit_boundary_retention_and_restart(service):
    async def run():
        cfg = config()
        cfg["routes"]["demo"]["targets"] = cfg["routes"]["demo"]["targets"][:1]
        cfg["retain_requests"] = 1

        async with service(lambda req: httpx.Response(200, json=NATIVE), cfg) as (gw, api):
            account, = provision(gw, "native", {"label": "Rolling", "key": "rolling",
                                                "rolling_limits": [{"requests": 1, "window_s": 60},
                                                                   {"requests": 500, "window_s": 86400}]})
            assert (await post(api)).status_code == 200
            now = time.time()
            with gw.store.db:
                gw.store.db.execute("UPDATE rolling_usage SET charged_at=?, expires=?", (now - 60, now))
            # Exactly at the window boundary is outside the preceding rolling window.
            assert gw.routing.rolling(account.id, "", account.rolling_limits[0], now)["available"] == 1
            with gw.store.db:
                gw.store.db.execute("UPDATE rolling_usage SET charged_at=?, expires=?", (now - 59.999, now + 0.001))
            assert gw.routing.rolling(account.id, "", account.rolling_limits[0], now)["available"] == 0
            with gw.store.db:
                gw.store.db.execute("UPDATE rolling_usage SET charged_at=?, expires=?", (now - 1, now + 86399))
            gw.store.evict(0, None)
            assert gw.store.inspect(1) is None
            assert gw.routing.rolling(account.id, "", account.rolling_limits[0], now)["available"] == 0
            assert abs(gw.routing.rolling(account.id, "", account.rolling_limits[0], now)["next_release"]
                       - (now - 1 + 60)) < 0.01
            assert gw.store.db.execute("SELECT count(*) FROM rolling_usage").fetchone()[0] == 1
            assert gw.store.db.execute("SELECT expires-charged_at FROM rolling_usage").fetchone()[0] == 86400.0
            cfg = json.loads(gw.config.text)
            cfg["connections"]["native"]["auth"] = "api_key"
            gw.save_section(json.dumps(cfg), {"native": [{"id": account.id, "label": "Rolling", "key": "rolling",
                                                          "rolling_limits": [{"requests": 1, "window_s": 120},
                                                                             {"requests": 500, "window_s": 86400}]}]})
            assert gw.routing.rolling(account.id, "", gw.config.pool("native")[0].rolling_limits[0],
                                      now)["available"] == 0
            gw.store.evict(0, None)
            assert gw.store.db.execute("SELECT count(*) FROM rolling_usage").fetchone()[0] == 1
            cfg = json.loads(gw.config.text)

        async with service(lambda req: httpx.Response(200, json=NATIVE), cfg) as (gw, api):
            denied = await post(api)
            assert denied.status_code == 429 and not record(gw, denied)["attempts"]
            assert gw.store.db.execute("SELECT count(*) FROM rolling_usage").fetchone()[0] == 1
            with gw.store.db:
                gw.store.db.execute("UPDATE rolling_usage SET expires=?", (time.time() - 1,))
            gw.store.evict(0, None)
            assert gw.store.db.execute("SELECT count(*) FROM rolling_usage").fetchone()[0] == 0
    asyncio.run(run())

def test_managed_rolling_limits_persist_without_secrets(tmp_path, monkeypatch):
    from estuary_gateway.transports.registry import TRANSPORTS
    from estuary_gateway.transports.contract import Capabilities

    class Managed:
        capabilities = Capabilities(auth=("managed",), managed=True)

    monkeypatch.setitem(TRANSPORTS, "managed-test", Managed)
    path = tmp_path / "managed.sqlite"
    config_path = tmp_path / "config.json"
    config_path.write_text(json.dumps(config()))
    first = Gateway(config_path, path)
    try:
        cfg = config()
        cfg["connections"]["native"]["auth"] = "managed"
        cfg["connections"]["native"]["transport"] = "managed-test"
        cfg["connections"]["native"].pop("credential_selection", None)
        first.apply(json.dumps(cfg))
        account = first.credentials.create_managed("native", "Managed")
        managed = replace(
            account, enabled=True,
            rolling_limits=[RollingLimit(requests=3, window_s=30), RollingLimit(requests=20, window_s=3600)],
            model_rolling_limits={"native-demo": [RollingLimit(requests=1, window_s=10)]})
        first.save_section(json.dumps(cfg), {"native": [managed.public()]})
    finally:
        first.store.db.close()
    second = Gateway(config_path, path)
    try:
        account, = second.config.pool("native")
        assert account.managed and account.secret == ""
        assert [limit.model_dump() for limit in account.rolling_limits] == [
            {"requests": 3, "window_s": 30}, {"requests": 20, "window_s": 3600}]
        assert [limit.model_dump() for limit in account.model_rolling_limits["native-demo"]] == [
            {"requests": 1, "window_s": 10}]
    finally:
        second.store.db.close()
