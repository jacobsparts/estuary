import asyncio
import json

import httpx
import pytest

from estuary_gateway.config import Config, Credential
from estuary_gateway.gateway import Gateway
from estuary_gateway.transports.registry import TRANSPORTS
from estuary_gateway.transports.chat import Chat
from estuary_gateway.transports.contract import AttemptFailure, Capabilities, Interaction, ProtocolError
from test_gateway import provision, record


def sse(events, named=False):
    return "".join(
        (f"event: {event['type']}\n" if named else "")
        + f"data: {json.dumps(event)}\n\n"
        for event in events
    )


def responses_fixture(parts, metadata=False):
    response = {"id": "resp_fixture", "status": "completed", "output": [
        {"type": "message", "id": "msg_fixture", "role": "assistant", "status": "completed",
         "content": [{"type": "output_text", "text": part, "annotations": []} for part in parts]}
    ]}
    events = [{"type": "response.created", "response": {**response, "status": "in_progress", "output": []}}]
    for index, part in enumerate(parts):
        events.append({"type": "response.output_text.delta", "output_index": 0,
                       "content_index": index, "item_id": "msg_fixture", "delta": part})
    if metadata:
        events.append({"type": "response.metadata", "metadata": {}})
    events.append({"type": "response.completed", "response": response})
    return sse(events, named=True)


def chat_fixture(model):
    head = {"id": "chat_fixture", "model": model, "object": "chat.completion.chunk"}
    return sse([
        {**head, "choices": [{"index": 0, "delta": {"role": "assistant", "content": "O"}}]},
        {**head, "choices": [{"index": 0, "delta": {"content": "K"}}]},
        {**head, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]},
        {**head, "choices": [], "usage": {"prompt_tokens": 6, "completion_tokens": 2, "total_tokens": 8}},
    ]) + "data: [DONE]\n\n"


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("tool_only", [False, True])
def test_chat_plaintext_reasoning_round_trip(stream, tool_only):
    fragments = ["  Think\n", "雪 "]
    text = "".join(fragments)
    calls = [{"id": f"call_{i}", "type": "function",
              "function": {"name": "lookup", "arguments": json.dumps({"value": i})}}
             for i in range(2)] if tool_only else []
    finish = "tool_calls" if tool_only else "stop"
    visible = "" if tool_only else "Visible answer"
    user = {"role": "user", "content": "Start"}

    async def run():
        events = []

        async def publish(kind, event):
            events.append((kind, json.loads(json.dumps(event))))

        if stream:
            deltas = [{"role": "assistant", "content": "", "reasoning_content": None},
                      *({"reasoning_content": fragment} for fragment in fragments),
                      {"content": visible, "tool_calls": [dict(call, index=i) for i, call in enumerate(calls)]}]
            wire = sse([{"choices": [{"delta": delta}]} for delta in deltas] +
                       [{"choices": [{"delta": {}, "finish_reason": finish}]}]) + "data: [DONE]\n\n"
            raw, response = await Chat._stream(httpx.Response(200, text=wire), 8192, publish)
            assert raw["choices"][0]["message"]["reasoning_content"] == text
        else:
            response = await Chat._complete({"choices": [{"message": {"role": "assistant",
                "reasoning_content": text, "content": visible, "tool_calls": calls}, "finish_reason": finish}]})

        reasoning, *items = response["output"]
        assert reasoning["id"].startswith("rs_")
        assert reasoning == {"type": "reasoning", "id": reasoning["id"], "status": "completed",
                             "content": [{"type": "reasoning_text", "text": text}], "summary": []}
        assert [item["type"] for item in items] == (["function_call"] * 2 if tool_only else ["message"])
        if stream:
            added = [event for kind, event in events if kind == "response.output_item.added"]
            assert added[0]["item"]["id"] == reasoning["id"]
            deltas = [event for kind, event in events if kind == "response.reasoning_text.delta"]
            assert [event["delta"] for event in deltas] == fragments
            done, = [event for kind, event in events if kind == "response.reasoning_text.done"]
            assert done["text"] == text
            assert all((event["output_index"], event["content_index"], event["item_id"]) ==
                       (0, 0, reasoning["id"]) for event in [*deltas, done])
            assert events[-1][0] == "response.completed"
            assert events[-1][1]["response"] == response

        results = [{"type": "function_call_output", "call_id": call["id"], "output": "found"} for call in calls]
        later = {"role": "user", "content": "Continue"}
        history = [user, *response["output"], *results, later,
                   {"type": "reasoning", "summary": [{"type": "summary_text", "text": "not plaintext"}],
                    "encrypted_content": "opaque"},
                   {"type": "reasoning", "content": [{"type": "reasoning_text", "text": "next "},
                                                      {"type": "reasoning_text", "text": "thought"}]},
                   {"role": "assistant", "content": "Next answer"}]
        messages = Chat._payload({"input": history}, "model", stream)["messages"]
        expected = {"role": "assistant", "reasoning_content": text}
        if tool_only:
            expected["tool_calls"] = calls
        else:
            expected["content"] = [{"type": "text", "text": visible}]
        assert messages == [user, expected, *({"role": "tool", "tool_call_id": call["id"], "content": "found"}
                                              for call in calls), later,
                            {"role": "assistant", "content": "Next answer", "reasoning_content": "next thought"}]

    asyncio.run(run())


@pytest.mark.parametrize("continuation, rejected", [
    ({"function": {"name": ""}}, False),
    ({"function": {"name": "different"}}, True),
    ({"id": "call_other"}, True),
])
def test_chat_tool_continuation_preserves_identity(continuation, rejected):
    def chunk(delta, finish=None):
        return {"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}

    args = '{"value":1}'
    initial = {"index": 0, "id": "call_fixture", "type": "function",
               "function": {"name": "lookup", "arguments": args[:5]}}
    later = {**continuation, "index": 0, "function": {
        **continuation.get("function", {}), "arguments": args[5:]}}
    wire = sse([chunk({"tool_calls": [initial]}), chunk({"tool_calls": [later]}),
                chunk({}, "tool_calls")]) + "data: [DONE]\n\n"

    async def run():
        events = []

        async def publish(kind, body):
            events.append((kind, body))

        response = httpx.Response(200, text=wire)
        if rejected:
            with pytest.raises(ProtocolError, match="Chat tool id or name changed mid-stream"):
                await Chat._stream(response, 4096, publish)
            return
        raw, result = await Chat._stream(response, 4096, publish)
        assert events[-1][0] == "response.completed"
        assert len(result["output"]) == 1
        call = result["output"][0]
        assert (call["call_id"], call["name"], call["arguments"]) == ("call_fixture", "lookup", args)
        assert raw["choices"][0]["message"]["tool_calls"] == [
            {"id": "call_fixture", "type": "function", "function": {"name": "lookup", "arguments": args}}]

    asyncio.run(run())


@pytest.mark.parametrize("model, transport, parts, metadata, content_type", [
    ("hy4flash-free", "chat", ["OK"], False, "text/event-stream"),
    ("gpt-6-luna", "responses", ["OK"], True, "text/event-stream"),
    ("gemini-4-hydrogen-low", "responses", ["O", "K"], False, "text/event-stream"),
    ("cx/gpt-6.2-sol", "responses", ["OK"], False, "text/plain"),
])
def test_provider_stream_shapes(tmp_path, model, transport, parts, metadata, content_type):
    # Reduced, synthetic fixtures for the stream shapes seen in live verification.
    connection = {"base_url": "http://provider.test/v1", "transport": transport, "models": {model: {}}}
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "connections": {"provider": connection},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": model}]}},
    }))

    def upstream(req):
        body = json.loads(req.content)
        assert body["model"] == model and body["stream"] is True
        if transport == "chat":
            assert req.url.path == "/v1/chat/completions"
            assert req.headers["authorization"] == "Bearer dummy"
            assert body["messages"] == [{"role": "user", "content": "Say OK."}]
            assert body["stream_options"] == {"include_usage": True}
            wire = chat_fixture(model)
        else:
            assert req.url.path == "/v1/responses"
            assert "authorization" not in req.headers
            assert body["input"] == "Say OK."
            wire = responses_fixture(parts, metadata)
        return httpx.Response(200, text=wire, headers={"content-type": content_type})

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(upstream))
        _, token = gateway.credentials.create_client("Compatibility test")
        if transport == "chat":
            provision(gateway, "provider", {"label": "Test provider", "key": "dummy"})
        async with gateway.lifespan(gateway.app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway.app), base_url="http://gateway.test",
        ) as client:
            result = await client.post("/v1/responses", headers={"authorization": "Bearer " + token},
                                       json={"model": "demo", "input": "Say OK.", "stream": True})
            assert result.status_code == 200
            assert result.headers["content-type"] == "text/event-stream"
            events = [json.loads(line[6:]) for line in result.text.splitlines() if line.startswith("data: ")]
            assert events[-1]["type"] == "response.completed"
            assert not any(event["type"] == "error" for event in events)
            assert any(event["type"] == "response.metadata" for event in events) == metadata
            final = events[-1]["response"]
            assert final["status"] == "completed"
            assert [part["text"] for part in final["output"][0]["content"]] == parts
            deltas = [event for event in events if event["type"] == "response.output_text.delta"]
            assert "".join(event["delta"] for event in deltas) == "OK"
            if transport == "chat":
                assert final["usage"]["total_tokens"] == 8
                assert [event["content_index"] for event in deltas] == [0, 0]
            else:
                assert final["id"] == "resp_fixture"
                assert [event["content_index"] for event in deltas] == list(range(len(parts)))
            attempt = gateway.store.db.execute("SELECT status, outcome FROM attempts WHERE request_id = ?",
                                               (result.headers["x-request-id"],)).fetchone()
            assert tuple(attempt) == (200, "success")

    asyncio.run(run())


def test_registered_transport_owns_payload_shape(tmp_path, monkeypatch):
    selections = []

    def last_in_order(accounts, previous):
        selections.append(([row.id for row in accounts], previous))
        return accounts[-1]

    class FixtureTransport:
        selection_strategies = {"last-in-order": last_in_order}

        async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
            assert body == {"model": "demo", "input": "Say OK."}
            assert model == "upstream-model" and upstream.base_url == "http://provider.test/v1"
            assert account.secret == "last" and stream is True and deadline > 0
            assert publish is None and services.submitted is not None
            return {"id": "resp_fixture", "object": "response", "status": "completed", "output": [
                {"type": "message", "id": "msg_fixture", "role": "assistant", "status": "completed",
                 "content": [{"type": "output_text", "text": "OK", "annotations": []}]}]}

    monkeypatch.setitem(TRANSPORTS, "fixture", FixtureTransport)
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "connections": {"provider": {"base_url": "http://provider.test/v1", "transport": "fixture",
                                     "force_stream": True, "credential_selection": "last-in-order", "models": {"upstream-model": {}}}},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": "upstream-model"}]}},
    }))

    def upstream(req):
        pytest.fail("the non-HTTP transport must not use the HTTP service")

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(upstream))
        _, token = gateway.credentials.create_client("Transport test")
        accounts = provision(gateway, "provider", {"label": "First", "key": "first"}, {"label": "Last", "key": "last"})
        async with gateway.lifespan(gateway.app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway.app), base_url="http://gateway.test",
        ) as client:
            result = await client.post("/v1/responses", headers={"authorization": "Bearer " + token},
                                       json={"model": "demo", "input": "Say OK."})
            assert result.status_code == 200
            assert result.headers["content-type"] == "application/json"
            assert result.json()["output"][0]["content"][0]["text"] == "OK"
            attempt = record(gateway, result)["attempts"][0]
            assert attempt["credential_id"] == accounts[-1].id and attempt["sent"] is None and not attempt["charged"]
        assert selections == [([row.id for row in accounts], None)]

    asyncio.run(run())

def test_non_http_fake_transport_signals_submission(tmp_path, monkeypatch):
    class FakeTransport:
        async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
            assert body == {"model": "demo", "input": "Say OK."}
            assert model == "upstream-model" and upstream.base_url == "http://provider.test/v1"
            assert account is None and stream is False and deadline > 0 and publish is None
            services.submitted({"fake_prompt": body["input"]})
            return {"id": "resp_fake", "object": "response", "status": "completed", "output": []}

    monkeypatch.setitem(TRANSPORTS, "fake", FakeTransport)
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "connections": {"provider": {"base_url": "http://provider.test/v1", "transport": "fake",
                                     "models": {"upstream-model": {}}}},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": "upstream-model"}]}},
    }))

    def upstream(req):
        pytest.fail("the non-HTTP fake transport must not send an HTTP request")

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(upstream))
        _, token = gateway.credentials.create_client("Fake transport test")
        async with gateway.lifespan(gateway.app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway.app), base_url="http://gateway.test",
        ) as client:
            result = await client.post("/v1/responses", headers={"authorization": "Bearer " + token},
                                       json={"model": "demo", "input": "Say OK."})
            assert result.status_code == 200 and result.json()["id"] == "resp_fake"
            attempt = record(gateway, result)["attempts"][0]
            assert attempt["sent"] == {"fake_prompt": "Say OK."} and attempt["charged"]

    asyncio.run(run())


def test_declared_capabilities_constrain_configuration(tmp_path, monkeypatch):
    class RestrictedTransport:
        capabilities = Capabilities(auth=("none",), proxy=False)

    monkeypatch.setitem(TRANSPORTS, "restricted", RestrictedTransport)
    base = {"base_url": "http://provider.test/v1", "transport": "restricted", "models": {"model": {}}}

    def config(connection, **extra):
        return json.dumps({"proxies": {"local": "http://proxy.test"},
                           "connections": {"provider": {**base, **connection}},
                           "routes": {"demo": {"targets": [{"connection": "provider", "model": "model"}]}}, **extra})

    Config(config({}))
    for unsupported in ({"auth": "api_key"}, {"catalog_polling": True},
                        {"quota_sync": {"path": "/limits"}}):
        with pytest.raises(ValueError, match="does not support|does not provide"):
            Config(config(unsupported))

    credential = Credential("one", "One", "secret", "local", None, {})
    with pytest.raises(ValueError, match="does not support credential proxies"):
        Config(config({}), {"provider": (credential,)})

def test_non_http_transport_classifies_credential_failover(tmp_path, monkeypatch):
    calls = []

    class FailoverTransport:
        async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
            calls.append(account.id)
            if len(calls) == 1:
                raise AttemptFailure("credential_unavailable", "Upstream credential is unavailable",
                                     status=429, client_status=429, cooldown=60, retryable=True)
            return {"id": "resp_failover", "object": "response", "status": "completed", "output": []}

    monkeypatch.setitem(TRANSPORTS, "failover", FailoverTransport)
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "connections": {"provider": {"base_url": "http://provider.test/v1", "transport": "failover",
                                     "models": {"upstream-model": {}}}},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": "upstream-model"}]}},
    }))

    def upstream(req):
        pytest.fail("the non-HTTP transport must not use the HTTP service")

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(upstream))
        _, token = gateway.credentials.create_client("Failover test")
        one, two = provision(gateway, "provider", {"label": "One", "key": "one"},
                             {"label": "Two", "key": "two"})
        async with gateway.lifespan(gateway.app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway.app), base_url="http://gateway.test",
        ) as client:
            result = await client.post("/v1/responses", headers={"authorization": "Bearer " + token},
                                       json={"model": "demo", "input": "Say OK."})
            assert result.status_code == 200 and result.json()["id"] == "resp_failover"
            attempts = record(gateway, result)["attempts"]
            assert [attempt["credential_id"] for attempt in attempts] == [one.id, two.id]
            assert attempts[0]["outcome"] == "failure" and attempts[0]["status"] == 429
            assert one.id in gateway.routing.credential_throttle
        assert calls == [one.id, two.id]

    asyncio.run(run())

def test_managed_account_transport_lifecycle_is_private_and_session_bound(tmp_path, monkeypatch):
    events = []

    class ManagedTransport:
        capabilities = Capabilities(auth=("managed",), managed=True)

        async def startup(self, database):
            self.db = database
            database.execute("CREATE TABLE IF NOT EXISTS fake_private_accounts (account_id TEXT PRIMARY KEY, secret TEXT)")
            database.commit()

        async def enroll(self, upstream, account, services, *, interaction_id, reconnect):
            events.append(("enroll", interaction_id, reconnect))
            self.db.execute("INSERT OR REPLACE INTO fake_private_accounts VALUES (?, ?)",
                            (account.id, "provider-secret"))
            self.db.commit()
            return Interaction("input", "Enter the provider code.", label="Provider code", ttl_s=30)

        async def continue_enrollment(self, upstream, account, services, *, interaction_id, value):
            events.append(("continue", interaction_id, value))
            if value == "done":
                return None
            return Interaction("wait", "Approval is pending.", ttl_s=30)

        async def cancel_enrollment(self, upstream, account, services, *, interaction_id):
            events.append(("cancel", interaction_id))

        async def inspect(self, upstream, account, services):
            return {"plan": "pro", "status": "active"}

        async def remove(self, upstream, account, services):
            self.db.execute("DELETE FROM fake_private_accounts WHERE account_id=?", (account.id,))
            self.db.commit()

    monkeypatch.setitem(TRANSPORTS, "managed-fixture", ManagedTransport)
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "connections": {"provider": {"base_url": "http://provider.test/v1", "transport": "managed-fixture",
                                     "auth": "managed", "models": {"upstream-model": {}}}},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": "upstream-model"}]}},
    }))

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(
            lambda request: pytest.fail("managed lifecycle must not use HTTP")))
        async with gateway.lifespan(gateway.app):
            session = b"operator-session"
            started = await gateway.managed_account(session, {"action": "enroll", "connection": "provider",
                                                               "label": "Primary"})
            account_id, interaction_id = started["id"], started["interaction_id"]
            assert started["interaction"] == {"kind": "input", "message": "Enter the provider code.",
                                              "label": "Provider code"}
            assert gateway.credentials.managed("provider", account_id).enabled is False
            assert gateway.credentials.managed("provider", account_id).secret == ""

            with pytest.raises(ValueError, match="another session"):
                await gateway.managed_account(b"other-session", {"action": "continue", "interaction_id": interaction_id,
                                                               "value": "done"})

            pending = await gateway.managed_account(session, {"action": "continue", "interaction_id": interaction_id,
                                                             "value": "wait"})
            assert pending["interaction"]["kind"] == "wait"
            completed = await gateway.managed_account(session, {"action": "continue", "interaction_id": interaction_id,
                                                                "value": "done"})
            assert completed == {"ok": True, "enabled": True}
            assert gateway.credentials.managed("provider", account_id).enabled is True

            reconnect = await gateway.managed_account(session, {"action": "reconnect", "connection": "provider",
                                                                "id": account_id})
            assert await gateway.managed_account(session, {"action": "cancel",
                                                           "interaction_id": reconnect["interaction_id"]}) == {"ok": True}
            assert gateway.credentials.managed("provider", account_id).enabled is True

            inspected = await gateway.managed_account(session, {"action": "inspect", "connection": "provider",
                                                                "id": account_id})
            assert inspected == {"id": account_id, "details": {"plan": "pro", "status": "active"}}
            assert await gateway.managed_account(session, {"action": "disable", "connection": "provider",
                                                           "id": account_id}) == {"ok": True, "enabled": False}
            assert await gateway.managed_account(session, {"action": "enable", "connection": "provider",
                                                           "id": account_id}) == {"ok": True, "enabled": True}

            columns = {row["name"] for row in gateway.store.db.execute("PRAGMA table_info(managed_accounts)")}
            assert "secret" not in columns and "key" not in columns
            stored = gateway.store.db.execute("SELECT * FROM managed_accounts WHERE id=?", (account_id,)).fetchone()
            assert "provider-secret" not in tuple(stored)
            assert gateway.store.db.execute("SELECT secret FROM fake_private_accounts WHERE account_id=?",
                                            (account_id,)).fetchone()["secret"] == "provider-secret"

            assert await gateway.managed_account(session, {"action": "remove", "connection": "provider",
                                                           "id": account_id}) == {"ok": True}
            assert gateway.credentials.managed("provider", account_id) is None
            assert gateway.store.db.execute("SELECT 1 FROM fake_private_accounts").fetchone() is None
        assert [event[0] for event in events] == ["enroll", "continue", "continue", "enroll", "cancel"]

    asyncio.run(run())


def test_managed_accounts_infer_persist_and_cannot_be_orphaned(tmp_path, monkeypatch):
    inferred = []

    class ManagedTransport:
        capabilities = Capabilities(auth=("managed",), managed=True)

        async def startup(self, database):
            self.db = database
            database.execute("CREATE TABLE IF NOT EXISTS fake_private_accounts (account_id TEXT PRIMARY KEY, secret TEXT)")
            database.commit()

        async def enroll(self, upstream, account, services, *, interaction_id, reconnect):
            self.db.execute("INSERT OR REPLACE INTO fake_private_accounts VALUES (?, ?)",
                            (account.id, "secret-" + account.id))
            self.db.commit()
            return Interaction("wait", "Approval is pending.", ttl_s=30)

        async def continue_enrollment(self, upstream, account, services, *, interaction_id, value):
            return None

        async def cancel_enrollment(self, upstream, account, services, *, interaction_id):
            pass

        async def inspect(self, upstream, account, services):
            return {"plan": "pro", "account": account.id}

        async def remove(self, upstream, account, services):
            self.db.execute("DELETE FROM fake_private_accounts WHERE account_id=?", (account.id,))
            self.db.commit()

        async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
            secret = self.db.execute("SELECT secret FROM fake_private_accounts WHERE account_id=?",
                                     (account.id,)).fetchone()["secret"]
            inferred.append((account.id, secret))
            return {"id": "resp_managed", "object": "response", "status": "completed", "output": []}

    monkeypatch.setitem(TRANSPORTS, "managed-inference", ManagedTransport)
    path = tmp_path / "config.json"
    path.write_text(json.dumps({
        "proxies": {"local": "http://proxy.test"},
        "connections": {"provider": {"base_url": "http://provider.test/v1", "transport": "managed-inference",
                                     "auth": "managed", "models": {"upstream-model": {}}}},
        "routes": {"demo": {"targets": [{"connection": "provider", "model": "upstream-model"}]}},
    }))

    async def run():
        gateway = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(
            lambda request: pytest.fail("managed inference must not use HTTP")))
        _, token = gateway.credentials.create_client("Managed inference test")
        headers = {"authorization": "Bearer " + token}
        async with gateway.lifespan(gateway.app), httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway.app), base_url="http://gateway.test",
        ) as client:
            session = b"operator-session"

            async def enroll(label, complete=True):
                started = await gateway.managed_account(session, {"action": "enroll", "connection": "provider",
                                                                  "label": label})
                if complete:
                    await gateway.managed_account(session, {"action": "continue",
                                                            "interaction_id": started["interaction_id"],
                                                            "value": "done"})
                return started["id"], started["interaction_id"]

            first, interaction_id = await enroll("First", complete=False)
            pending = await client.post("/v1/responses", headers=headers, json={"model": "demo", "input": "hi"})
            assert pending.status_code == 503 and inferred == []
            assert await gateway.managed_account(session, {"action": "continue",
                                                           "interaction_id": interaction_id,
                                                           "value": "done"}) == {"ok": True, "enabled": True}
            second, _ = await enroll("Second")

            gateway.save_section(gateway.config.text, {"provider": [
                {"id": second, "label": "Backup", "enabled": True},
                {"id": first, "label": "Renamed", "proxy": "local", "enabled": True},
            ]})
            rows = gateway.config.credentials["provider"]
            assert [(row.id, row.label, row.proxy, row.enabled) for row in rows] == [
                (second, "Backup", None, True), (first, "Renamed", "local", True)]
            assert [row["position"] for row in gateway.store.db.execute(
                "SELECT position FROM managed_accounts ORDER BY position")] == [0, 1]
            restarted = Gateway(path, tmp_path / "log.sqlite", transport=httpx.MockTransport(
                lambda request: pytest.fail("managed inference must not use HTTP")))
            try:
                persisted = restarted.config.credentials["provider"]
                assert [(row.id, row.label, row.proxy, row.enabled) for row in persisted] == [
                    (second, "Backup", None, True), (first, "Renamed", "local", True)]
                assert restarted.config.proxy_url(persisted[1]) == "http://proxy.test"
            finally:
                restarted.store.db.close()

            result = await client.post("/v1/responses", headers=headers, json={"model": "demo", "input": "hi"})
            assert result.status_code == 200 and result.json()["id"] == "resp_managed"
            assert inferred == [(second, "secret-" + second)]
            assert record(gateway, result)["attempts"][0]["credential_id"] == second

            assert await gateway.managed_account(session, {"action": "disable", "connection": "provider",
                                                           "id": second}) == {"ok": True, "enabled": False}
            result = await client.post("/v1/responses", headers=headers, json={"model": "demo", "input": "hi"})
            assert result.status_code == 200 and inferred[-1] == (first, "secret-" + first)

            inspected = await gateway.managed_account(session, {"action": "inspect", "connection": "provider",
                                                                "id": first})
            assert inspected == {"id": first, "details": {"plan": "pro", "account": first}}

            deleted = json.loads(gateway.config.text)
            del deleted["connections"]["provider"]
            deleted["routes"] = {}
            with pytest.raises(ValueError, match="Remove managed accounts before deleting"):
                gateway.save_section(json.dumps(deleted), {})
            assert gateway.store.db.execute("SELECT count(*) FROM managed_accounts").fetchone()[0] == 2
            assert gateway.store.db.execute("SELECT count(*) FROM fake_private_accounts").fetchone()[0] == 2

            for account_id in (second, first):
                assert await gateway.managed_account(session, {"action": "remove", "connection": "provider",
                                                               "id": account_id}) == {"ok": True}
            assert gateway.store.db.execute("SELECT 1 FROM fake_private_accounts").fetchone() is None

    asyncio.run(run())
