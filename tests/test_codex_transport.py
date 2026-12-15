import asyncio
import base64
import json
import sqlite3
from pathlib import Path
import time
from types import SimpleNamespace

import httpx
import pytest

from estuary_gateway.transports.codex import Codex, DEFAULT_CLIENT_VERSION, VERSION_URL
from estuary_gateway.transports.contract import (AttemptFailure, ProjectionError, ProtocolError,
                                                 Services, Upstream)

ACCOUNT = SimpleNamespace(id="managed-one")
UPSTREAM = Upstream("https://ignored.example", 1024 * 1024)

def token(account_id="provider-one", email="user@example.test", plan="pro", expiry=None):
    claims = {"email": email, "exp": expiry if expiry is not None else time.time() + 3600,
              "https://api.openai.com/auth": {"chatgpt_account_id": account_id,
                                              "chatgpt_plan_type": plan}}
    encode = lambda value: base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")
    return ".".join((encode({"alg": "none"}), encode(claims), "signature"))

def response_stream():
    final = {"id": "resp_codex", "status": "completed", "output": [
        {"type": "message", "id": "msg_codex", "role": "assistant", "status": "completed",
         "content": [{"type": "output_text", "text": "OK", "annotations": []}]}]}
    events = [{"type": "response.created", "response": {**final, "status": "in_progress", "output": []}},
              {"type": "response.completed", "response": final}]
    return "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events)

def with_enrollment(handler):
    def wrapped(request):
        path = request.url.path
        if (path.endswith("/deviceauth/usercode") or path.endswith("/deviceauth/token")
                or (path == "/oauth/token"
                    and request.headers["content-type"].startswith("application/x-www-form-urlencoded"))):
            return enrollment_handler()(request)
        return handler(request)
    return wrapped

def client(handler):
    return httpx.AsyncClient(transport=httpx.MockTransport(with_enrollment(handler)), trust_env=False)

async def enrolled(handler, *, account_id="provider-one"):
    adapter = Codex()
    database = sqlite3.connect(":memory:")
    await adapter.startup(database)
    http = client(handler)
    services = Services(http)
    await adapter.enroll(UPSTREAM, ACCOUNT, services, interaction_id="interaction", reconnect=False)
    await adapter.continue_enrollment(UPSTREAM, ACCOUNT, services, interaction_id="interaction", value=None)
    await adapter.continue_enrollment(UPSTREAM, ACCOUNT, services, interaction_id="interaction", value=None)
    return adapter, database, http, services

def enrollment_handler(account_id="provider-one"):
    def handler(request):
        path = request.url.path
        if path.endswith("/deviceauth/usercode"):
            return httpx.Response(200, json={"device_auth_id": "device", "user_code": "CODE-123"})
        if path.endswith("/deviceauth/token"):
            return httpx.Response(200, json={"authorization_code": "authorization", "code_verifier": "verifier"})
        if path == "/oauth/token":
            return httpx.Response(200, json={"id_token": token(account_id), "access_token": token(account_id),
                                             "refresh_token": "refresh-one"})
        raise AssertionError(path)
    return handler

def test_managed_roster_persists_the_selected_proxy_without_credentials():
    from estuary_gateway.credentials import Credentials

    database = sqlite3.connect(":memory:")
    database.row_factory = sqlite3.Row
    credentials = Credentials(database)
    try:
        account = credentials.create_managed("codex", "Primary", "codex-proxy")
        assert credentials.managed("codex", account.id).proxy == "codex-proxy"
        assert credentials.set_managed_proxy("codex", account.id, "other-proxy")
        stored = credentials.managed("codex", account.id)
        assert stored.proxy == "other-proxy" and stored.secret == "" and stored.managed is True
        assert not credentials.set_managed_proxy("unknown", account.id, None)
    finally:
        database.close()

def test_enrollment_identity_private_storage_and_inspection():
    async def run():
        adapter, database, http, services = await enrolled(enrollment_handler())
        try:
            row = database.execute("""SELECT provider_account_id,email,plan,access_token,refresh_token,id_token
                                      FROM codex_private_accounts""").fetchone()
            assert row[:3] == ("provider-one", "user@example.test", "pro")
            assert all(isinstance(value, str) and value for value in row[3:])
            details = await adapter.inspect(UPSTREAM, ACCOUNT, services)
            assert details["status"] == "active" and details["email"] == "user@example.test"
            assert not {"access_token", "refresh_token", "id_token"} & details.keys()
            assert database.execute("SELECT count(*) FROM codex_private_enrollments").fetchone()[0] == 0
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_reconnect_rejects_a_different_provider_identity():
    async def run():
        adapter, database, http, services = await enrolled(enrollment_handler())
        await http.aclose()
        calls = {"count": 0}

        def reconnect_handler(request):
            calls["count"] += 1
            identity = "provider-two" if calls["count"] == 3 else "provider-one"
            return enrollment_handler(identity)(request)

        http = httpx.AsyncClient(transport=httpx.MockTransport(reconnect_handler), trust_env=False)
        services = Services(http)
        try:
            await adapter.enroll(UPSTREAM, ACCOUNT, services, interaction_id="reconnect", reconnect=True)
            await adapter.continue_enrollment(UPSTREAM, ACCOUNT, services, interaction_id="reconnect", value=None)
            with pytest.raises(ValueError, match="different provider account"):
                await adapter.continue_enrollment(UPSTREAM, ACCOUNT, services, interaction_id="reconnect", value=None)
            assert database.execute("SELECT provider_account_id FROM codex_private_accounts").fetchone()[0] == "provider-one"
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

@pytest.mark.parametrize("content_type", ["text/event-stream; charset=utf-8", None, " "])
def test_json_client_forces_sse_and_sends_required_headers_and_defaults(content_type):
    requests = []

    async def run():
        def handler(request):
            if request.url.path == "/oauth/token":
                return enrollment_handler()(request)
            requests.append(request)
            assert str(request.url) == "https://chatgpt.com/backend-api/codex/responses"
            assert request.headers["accept"] == "text/event-stream"
            assert request.headers["openai-beta"] == "responses=experimental"
            assert request.headers["originator"] == "codex_cli_rs"
            assert request.headers["chatgpt-account-id"] == "provider-one"
            assert request.headers["version"] and request.headers["session_id"]
            payload = json.loads(request.content)
            assert payload["stream"] is True and payload["store"] is False
            assert payload["tool_choice"] == "auto" and payload["parallel_tool_calls"] is True
            assert payload["instructions"] == "" and payload["include"] == ["reasoning.encrypted_content"]
            assert payload["input"] == [{"role": "user", "content": "Say OK."}]
            headers = {} if content_type is None else {"content-type": content_type}
            return httpx.Response(200, content=response_stream().encode(), headers=headers)

        adapter, database, http, services = await enrolled(handler)
        submitted, observed = [], []
        services = Services(http, submitted.append, lambda *args: None, observed.append)
        try:
            original = {"model": "gateway-model", "input": "Say OK.", "stream": False}
            result = await adapter.infer(original, "gpt-codex", UPSTREAM, ACCOUNT, False,
                                         asyncio.get_running_loop().time() + 10, None, services)
            assert result["id"] == "resp_codex" and result["output"][0]["content"][0]["text"] == "OK"
            assert len(submitted) == 1 and observed == [result]
            assert original == {"model": "gateway-model", "input": "Say OK.", "stream": False}
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())
    assert len(requests) == 1

def test_headerless_body_still_requires_terminal_sse():
    async def run():
        adapter, database, http, services = await enrolled(
            lambda request: httpx.Response(200, content=b"not an SSE stream"))
        try:
            with pytest.raises(AttemptFailure) as error:
                await adapter.infer({"input": "hi"}, "gpt-codex", UPSTREAM, ACCOUNT, False,
                                    asyncio.get_running_loop().time() + 10, None, services)
            assert error.value.diagnostics == "Responses stream ended without a terminal response"
        finally:
            await adapter.shutdown()
            await http.aclose()
            database.close()
    asyncio.run(run())


def test_prompt_cache_session_is_stable_and_preserves_caller_key():
    async def run():
        sent = []

        def handler(request):
            sent.append((request.headers["session_id"], json.loads(request.content)))
            return httpx.Response(200, text=response_stream(), headers={"content-type": "text/event-stream"})

        adapter, database, http, services = await enrolled(handler)
        try:
            deadline = asyncio.get_running_loop().time() + 10
            for options in ({}, {"prompt_cache_key": "caller-key"}, {}):
                await adapter.infer({"input": "hi", **options}, "gpt-codex", UPSTREAM, ACCOUNT,
                                    False, deadline, None, services)
            assert [header for header, _ in sent] == [adapter.session_id] * 3
            assert [body["prompt_cache_key"] for _, body in sent] == [
                adapter.session_id, "caller-key", adapter.session_id]
        finally:
            await adapter.shutdown()
            await http.aclose()
            database.close()
    asyncio.run(run())


def test_concurrent_expiring_credentials_refresh_once_and_rotate():
    async def run():
        refreshes = []

        def handler(request):
            if request.url.path == "/oauth/token":
                if request.headers["content-type"] == "application/x-www-form-urlencoded":
                    return enrollment_handler()(request)
                refreshes.append(json.loads(request.content)["refresh_token"])
                return httpx.Response(200, json={"access_token": token(expiry=time.time() + 3600),
                                                 "refresh_token": "refresh-two"})
            if request.url.path.endswith("/backend-api/codex/responses"):
                return httpx.Response(200, text=response_stream(), headers={"content-type": "text/event-stream"})
            raise AssertionError(request.url)

        adapter, database, http, services = await enrolled(handler)
        try:
            database.execute("UPDATE codex_private_accounts SET expires_at=0")
            database.commit()
            results = await asyncio.gather(*[
                adapter.infer({"input": "hi"}, "gpt-codex", UPSTREAM, ACCOUNT, False,
                              asyncio.get_running_loop().time() + 10, None, services) for _ in range(12)])
            assert all(result["id"] == "resp_codex" for result in results)
            assert refreshes == ["refresh-one"]
            stored = database.execute("SELECT refresh_token,access_token FROM codex_private_accounts").fetchone()
            assert stored[0] == "refresh-two" and stored[1] != token()
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_401_refreshes_and_replays_at_most_once():
    async def run():
        state = {"responses": 0, "refreshes": 0, "submitted": 0}

        def handler(request):
            if request.url.path == "/oauth/token":
                if request.headers["content-type"] == "application/x-www-form-urlencoded":
                    return enrollment_handler()(request)
                state["refreshes"] += 1
                return httpx.Response(200, json={"access_token": token(expiry=time.time() + 3600),
                                                 "refresh_token": "refresh-two"})
            if request.url.path.endswith("/backend-api/codex/responses"):
                state["responses"] += 1
                if state["responses"] == 1:
                    return httpx.Response(401, json={"error": {"message": "expired"}})
                return httpx.Response(200, text=response_stream(), headers={"content-type": "text/event-stream"})
            raise AssertionError(request.url)

        adapter, database, http, _ = await enrolled(handler)
        services = Services(http, lambda payload: state.update(submitted=state["submitted"] + 1))
        try:
            result = await adapter.infer({"input": "hi"}, "gpt-codex", UPSTREAM, ACCOUNT, False,
                                         asyncio.get_running_loop().time() + 10, None, services)
            assert result["status"] == "completed"
            assert state == {"responses": 2, "refreshes": 1, "submitted": 1}
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_second_401_is_a_credential_failure_without_unbounded_replay():
    async def run():
        state = {"responses": 0}

        def handler(request):
            if request.url.path == "/oauth/token":
                if request.headers["content-type"] == "application/x-www-form-urlencoded":
                    return enrollment_handler()(request)
                return httpx.Response(200, json={"access_token": token(expiry=time.time() + 3600),
                                                 "refresh_token": "refresh-two"})
            state["responses"] += 1
            return httpx.Response(401, json={"error": {"message": "secret provider detail"}})

        adapter, database, http, services = await enrolled(handler)
        try:
            with pytest.raises(AttemptFailure) as caught:
                await adapter.infer({"input": "hi"}, "gpt-codex", UPSTREAM, ACCOUNT, False,
                                    asyncio.get_running_loop().time() + 10, None, services)
            assert caught.value.kind == "credential_unavailable"
            assert "secret provider detail" not in str(caught.value)
            assert state["responses"] == 2
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_client_version_only_increases_and_survives_restart(tmp_path, monkeypatch):
    async def no_poll(self):
        await asyncio.Future()

    monkeypatch.setattr(Codex, "_poll_client_version", no_poll)

    def metadata(request):
        assert str(request.url) == VERSION_URL
        assert "authorization" not in request.headers and "chatgpt-account-id" not in request.headers
        result = next(replies)
        if result is None:
            raise httpx.ConnectError("offline", request=request)
        return result

    replies = iter([
        httpx.Response(200, json={"version": "0.200.9"}),
        httpx.Response(200, json={"version": "0.200.10"}),
        httpx.Response(200, json={"version": "0.200.9"}),
        httpx.Response(200, json={"version": "0.201.0-beta.1"}),
        httpx.Response(200, content=b"not JSON"),
        httpx.Response(503),
        None,
    ])
    path = tmp_path / "versions.sqlite"

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(metadata)) as http:
            for expected_versions in [["0.200.9", "0.200.10"] + ["0.200.10"] * 4, ["0.200.10"]]:
                database = sqlite3.connect(path)
                adapter = Codex()
                try:
                    await adapter.startup(database)
                    initial = DEFAULT_CLIENT_VERSION if len(expected_versions) > 1 else "0.200.10"
                    assert adapter.client_version == initial
                    for expected in expected_versions:
                        await adapter._check_client_version(http)
                        assert adapter.client_version == expected
                    assert database.execute("SELECT version FROM codex_private_client_version").fetchone() == ("0.200.10",)
                finally:
                    await adapter.shutdown()
                    database.close()
    asyncio.run(run())


def test_catalog_requires_complete_authoritative_discovery():
    async def run():
        def handler(request):
            if request.url.path == "/oauth/token":
                return enrollment_handler()(request)
            if request.url.path == "/backend-api/codex/models":
                assert request.url.params["client_version"] == request.headers["version"] == "0.200.10"
                assert request.headers["user-agent"] == "codex_cli_rs/0.200.10"
                return httpx.Response(200, json={"models": [{"slug": "gpt-6.3-astra", "visibility": "list", "context_window": 1000000},
                                                            {"slug": "hidden", "visibility": "hidden"}]})
            raise AssertionError(request.url)

        adapter, database, http, services = await enrolled(handler)
        try:
            adapter._remember_version("0.200.10")
            assert await adapter.catalog(UPSTREAM, ACCOUNT, services) == {"gpt-6.3-astra": {"context": 1000000}}
        finally:
            await http.aclose()
            database.close()

        async def incomplete():
            def handler(request):
                if request.url.path == "/oauth/token":
                    return enrollment_handler()(request)
                return httpx.Response(200, json={"models": [], "has_more": True})
            adapter, database, http, services = await enrolled(handler)
            try:
                with pytest.raises(ProtocolError):
                    await adapter.catalog(UPSTREAM, ACCOUNT, services)
            finally:
                await http.aclose()
                database.close()
        await incomplete()
    asyncio.run(run())

def test_invalid_projection_is_rejected_before_direct_provider_traffic():
    async def run():
        adapter = Codex()
        database = sqlite3.connect(":memory:")
        await adapter.startup(database)
        http = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: pytest.fail("no request")))
        try:
            with pytest.raises(ProjectionError):
                adapter._payload({"input": []}, "gpt-codex")
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_direct_and_proxy_accounts_use_their_selected_shared_clients(tmp_path):
    async def run():
        from estuary_gateway.config import Config, Credential
        from estuary_gateway.gateway import Gateway

        path = tmp_path / "config.json"
        path.write_text(json.dumps({
            "proxies": {"codex-proxy": "http://proxy.test:8080"},
            "connections": {"codex": {"transport": "codex", "auth": "managed",
                                      "models": {"gpt-codex": {}}}},
            "routes": {"codex": {"targets": [{"connection": "codex", "model": "gpt-codex"}]}},
        }))
        gateway = Gateway(path, tmp_path / "gateway.sqlite")
        direct = Credential("direct", "Direct", "", None, None, {}, True, True)
        proxied = Credential("proxied", "Proxied", "", "codex-proxy", None, {}, True, True)
        try:
            config = Config(path.read_text(), {"codex": (direct, proxied)})
            direct_upstream, direct_services = gateway.upstream_services(config, "codex", direct)
            direct_again_upstream, direct_again = gateway.upstream_services(config, "codex", direct)
            proxied_upstream, proxied_services = gateway.upstream_services(config, "codex", proxied)
            assert direct_upstream.base_url == direct_again_upstream.base_url == ""
            assert proxied_upstream.base_url == ""
            assert direct_services.http is direct_again.http
            assert direct_services.http is not proxied_services.http
            assert direct_services.http._mounts == {}
            assert len(proxied_services.http._mounts) == 1
            assert direct_services.http is gateway.client(config, direct)
            assert proxied_services.http is gateway.client(config, proxied)
            assert set(gateway.clients) == {None, "http://proxy.test:8080"}
        finally:
            for http in gateway.clients.values():
                await http.aclose()
            gateway.store.db.close()
    asyncio.run(run())

def test_codex_transport_switch_uses_its_only_supported_auth_mode():
    source = (Path(__file__).parents[1] / "ui" / "app.js").read_text()
    assert "if (!supported.auth.includes(conn.auth ?? 'none')) conn.auth = supported.auth[0] ?? 'none';" in source
    assert "if (!supported.base_url) delete conn.base_url;" in source

def reset_usage(*, used=95, reset=None):
    return {"rate_limit": {
        "primary_window": {"used_percent": 50, "reset_at": time.time() + 3600, "limit_window_seconds": 300},
        "secondary_window": {"used_percent": used, "reset_at": reset or time.time() + 90000,
                             "limit_window_seconds": 86400}}}

def reset_inventory(*, expires_at=None, available=True):
    return {"available_count": int(available), "credits": [{
        "status": "available" if available else "redeemed", "reset_type": "codex_rate_limits",
        "expires_at": expires_at if expires_at is not None else time.time() + 3600}]}

def reset_handler(*, usage=None, inventory=None, consume_status=200):
    state = {"calls": []}
    def handler(request):
        if request.url.path == "/oauth/token":
            return enrollment_handler()(request)
        state["calls"].append((request.method, request.url.path))
        if request.url.path == "/backend-api/wham/usage":
            return httpx.Response(200, json=usage or reset_usage())
        if request.url.path == "/backend-api/wham/rate-limit-reset-credits":
            return httpx.Response(200, json=inventory or reset_inventory())
        if request.url.path == "/backend-api/wham/rate-limit-reset-credits/consume":
            assert set(json.loads(request.content)) == {"redeem_request_id"}
            return httpx.Response(consume_status, json={"ok": consume_status == 200})
        raise AssertionError(request.url.path)
    return handler, state

def test_manual_reset_revalidates_posts_once_and_refreshes_afterward():
    async def run():
        handler, state = reset_handler()
        adapter, database, http, services = await enrolled(handler)
        try:
            result = await adapter.perform_action(UPSTREAM, ACCOUNT, services, name="apply_reset_credit")
            assert result["spent"] and len(result["redeem_request_id"]) == 36
            assert state["calls"] == [
                ("GET", "/backend-api/wham/usage"), ("GET", "/backend-api/wham/rate-limit-reset-credits"),
                ("POST", "/backend-api/wham/rate-limit-reset-credits/consume"),
                ("GET", "/backend-api/wham/usage"), ("GET", "/backend-api/wham/rate-limit-reset-credits")]
            details = await adapter.inspect(UPSTREAM, ACCOUNT, services)
            assert details["expirations"][0]["expires_at"] > time.time()
            assert database.execute("SELECT outcome FROM codex_private_reset_spends").fetchone()[0] == "consumed"
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_failed_spend_is_never_blindly_replayed():
    async def run():
        handler, state = reset_handler(consume_status=500)
        adapter, database, http, services = await enrolled(handler)
        try:
            with pytest.raises(ProtocolError):
                await adapter.perform_action(UPSTREAM, ACCOUNT, services, name="apply_reset_credit")
            with pytest.raises(ValueError, match="awaiting verification"):
                await adapter.perform_action(UPSTREAM, ACCOUNT, services, name="apply_reset_credit")
            consume = ("POST", "/backend-api/wham/rate-limit-reset-credits/consume")
            assert state["calls"].count(consume) == 1
            assert database.execute("SELECT outcome FROM codex_private_reset_spends").fetchone()[0] == "pending"
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())

def test_maintenance_only_fetches_due_account_data():
    async def run():
        handler, state = reset_handler()
        adapter, database, http, services = await enrolled(handler)
        roster = lambda: {"codex": ((ACCOUNT, UPSTREAM, services),)}
        usage = ("GET", "/backend-api/wham/usage")
        credits = ("GET", "/backend-api/wham/rate-limit-reset-credits")
        try:
            await adapter._maintenance_pass(roster)
            await adapter._maintenance_pass(roster)
            assert state["calls"] == [usage, credits]
            with database:
                database.execute("UPDATE codex_private_usage SET fetched_at=fetched_at-3601")
            await adapter._maintenance_pass(roster)
            assert state["calls"] == [usage, credits, usage]
            with database:
                database.execute("UPDATE codex_private_reset_credits SET fetched_at=fetched_at-43201")
            await adapter._maintenance_pass(roster)
            assert state["calls"] == [usage, credits, usage, credits]
            adapter._invalidate(ACCOUNT.id)
            await adapter._maintenance_pass(roster)
            assert state["calls"] == [usage, credits, usage, credits]
        finally:
            await adapter.shutdown()
            await http.aclose()
            database.close()
    asyncio.run(run())


@pytest.mark.parametrize("expires_in", [300, 3600])
def test_automatic_reset_requires_explicit_consent(expires_in):
    async def run():
        handler, state = reset_handler(inventory=reset_inventory(expires_at=time.time()+expires_in))
        adapter, database, http, services = await enrolled(handler)
        roster = lambda: {"codex": ((ACCOUNT, UPSTREAM, services),)}
        consume = ("POST", "/backend-api/wham/rate-limit-reset-credits/consume")
        try:
            await adapter._maintenance_pass(roster)
            assert consume not in state["calls"]
            await adapter.set_account_checkbox(ACCOUNT, name="reset_automation", checked=True)
            assert adapter.account_checkboxes(ACCOUNT)[0].checked is True
            await adapter._maintenance_pass(roster)
            assert state["calls"].count(consume) == 1
            await adapter.set_account_checkbox(ACCOUNT, name="reset_automation", checked=False)
            assert adapter.account_checkboxes(ACCOUNT)[0].checked is False
            await adapter._maintenance_pass(roster)
            assert state["calls"].count(consume) == 1
        finally:
            await adapter.shutdown()
            await http.aclose()
            database.close()
    asyncio.run(run())


def test_stagger_ping_publishes_usage_from_a_real_inference_request():
    async def run():
        calls, windows = [], []

        def handler(request):
            calls.append((request.method, request.url.path, json.loads(request.content)))
            return httpx.Response(200, text=response_stream(), headers={
                "content-type": "text/event-stream", "x-codex-primary-used-percent": "25"})

        adapter, database, http, _ = await enrolled(handler)
        try:
            await adapter._stagger_ping(ACCOUNT, UPSTREAM, Services(http, availability=windows.append))
            [(method, path, payload)] = calls
            assert (method, path) == ("POST", "/backend-api/codex/responses")
            assert payload["model"] == "gpt-5.6-luna" and payload["store"] is False
            assert windows[0][0]["used_percent"] == 25
            assert adapter._cached_usage(ACCOUNT.id)[1] == windows[0]
        finally:
            await adapter.shutdown()
            await http.aclose()
            database.close()
    asyncio.run(run())


def test_reset_aware_first_fill_reserves_last_five_percent(monkeypatch):
    adapter = Codex()
    other = SimpleNamespace(id="other")
    now = 1000
    windows = {ACCOUNT.id: [(1100, 95)], other.id: [(1200, 60)]}
    monkeypatch.setattr(adapter, "_cached_usage", lambda id: (now, [
        {"reset": reset, "used_percent": used} for reset, used in windows[id]]))
    inventory = {}
    monkeypatch.setattr(adapter, "_inventory", inventory.get)
    entries = ((ACCOUNT, UPSTREAM, None), (other, UPSTREAM, None))
    assert adapter._first_fill(entries, now) is other
    # Deadline outranks remaining quota, as in codex-gateway.
    windows[ACCOUNT.id] = [(1100, 60)]
    windows[other.id] = [(1200, 90)]
    assert adapter._first_fill(entries, now) is ACCOUNT
    assert adapter._first_fill(entries[1:], now) is other
    windows[other.id] = [(1100, 90)]
    assert adapter._first_fill(entries, now) is other
    windows[ACCOUNT.id] = [(1100, 95)]
    windows[other.id] = [(1200, 96)]
    assert adapter._first_fill(entries, now) is ACCOUNT
    inventory[other.id] = reset_inventory(expires_at=1050)
    assert adapter._first_fill(entries, now) is other
    windows[other.id] = [(1200, 100)]
    assert adapter._first_fill(entries, now) is ACCOUNT
    windows[ACCOUNT.id] = [(1100, 95), (1300, 100)]
    assert adapter._first_fill(entries, now) is None


@pytest.mark.parametrize("kind, stage", [(None, "first byte"),
    ("response.created", "thinking idle"), ("response.output_text.delta", "answering idle")])
def test_codex_stream_stall(monkeypatch, kind, stage):
    monkeypatch.setattr("estuary_gateway.transports.codex.PROGRESS_TIMEOUT_S", 0.02)

    class Stalled(httpx.AsyncByteStream):
        async def __aiter__(self):
            if kind is not None:
                yield ("data: " + json.dumps({"type": kind, "delta": "a"}) + "\n\n").encode()
            await asyncio.sleep(10)

    async def run():
        response = httpx.Response(200, stream=Stalled())
        try:
            with pytest.raises(AttemptFailure, match=stage) as exc:
                await Codex()._consume(response, UPSTREAM.max_bytes, None, Services(), ACCOUNT.id,
                                       asyncio.get_running_loop().time() + 0.02)
            assert exc.value.client_status == 504
        finally:
            await response.aclose()
    asyncio.run(run())


@pytest.mark.parametrize("content", ["first\n\nsecond", [
    {"type": "input_text", "text": "first"}, {"type": "input_text", "text": "second"}]])
def test_codex_promotes_leading_system_only(content):
    system = {"role": "system", "content": content}
    user = {"role": "user", "content": "hi"}
    developer = {"role": "developer", "content": "later"}
    body = {"input": [system, user, developer], "reasoning": {"effort": "medium"}}
    result = Codex()._payload(body, "test")
    assert result["instructions"] == "first\n\nsecond"
    assert result["input"] == [user, developer]
    assert result["reasoning"] == body["reasoning"]
    assert body["input"][0]["role"] == "system"
    explicit = Codex()._payload({**body, "instructions": "existing"}, "test")
    assert explicit["instructions"] == "existing"
    assert explicit["input"][0] == {**system, "role": "developer"}
    assert Codex()._payload({"input": [developer, user]}, "test")["input"] == [developer, user]

@pytest.mark.parametrize("cycle", ["for x in []:pass\n", "end=0\n" + "a" * 797 + "\n"])
def test_codex_aborts_exact_loop_before_terminal(cycle):
    async def run():
        text = "different prefix\n" + cycle * (11000 // len(cycle))
        stream = "".join("data: " + json.dumps({"type": "response.output_text.delta",
                         "delta": text[i:i+37]}) + "\n\n" for i in range(0, len(text), 37))
        with pytest.raises(AttemptFailure, match="repeated output") as exc:
            await Codex()._consume(httpx.Response(200, text=stream), UPSTREAM.max_bytes,
                                   None, Services(), ACCOUNT.id, asyncio.get_running_loop().time() + 5)
        assert exc.value.retryable and exc.value.kind == "target_failure"
        assert exc.value.client_status == 502
    asyncio.run(run())

def test_codex_guard_ignores_noncycles_and_separate_parts():
    from estuary_gateway.transports.codex import _LoopGuard
    guard = _LoopGuard()
    guard.check(0, "".join(f"same line\n{i}\n" for i in range(2000)))
    guard.check(1, "same line\n" * 600)
    guard.check(2, "same line\n" * 600)
    guard.check(3, " " * 9000)
    guard.check(4, "A" * 10000)

def test_codex_repairs_terminal_stream_output():
    async def run():
        events = [
            {"type": "response.output_text.delta", "delta": "hello"},
            {"type": "response.output_item.added", "item": {
                "type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup"}},
            {"type": "response.function_call_arguments.delta", "item_id": "fc_1", "delta": "{}"},
            {"type": "response.completed", "response": {"id": "resp_1", "output": []}},
        ]
        async def publish(kind, event):
            published.append(event)
        published = []
        stream = "".join(f"data: {json.dumps(event)}\n\n" for event in events)
        raw, result = await Codex()._consume(httpx.Response(200, text=stream), UPSTREAM.max_bytes,
                                              publish, Services(), ACCOUNT.id,
                                              asyncio.get_running_loop().time() + 60)
        assert raw["output"] == []
        assert result["output"][0]["content"][0]["text"] == "hello"
        assert result["output"][1]["arguments"] == "{}"
        assert published[-1]["response"] == result
    asyncio.run(run())


def test_fixed_endpoint_and_non_http_transports_do_not_require_base_url(monkeypatch):
    from estuary_gateway.config import Config
    from estuary_gateway.transports import TRANSPORTS

    codex = Config(json.dumps({
        "connections": {"codex": {"transport": "codex", "auth": "managed", "models": {"gpt-codex": {}}}},
        "routes": {"codex": {"targets": [{"connection": "codex", "model": "gpt-codex"}]}},
    }))
    assert codex.spec.connections["codex"].base_url is None
    for unsupported in ("none", "api_key"):
        with pytest.raises(ValueError, match="does not support"):
            Config(json.dumps({
                "connections": {"codex": {"transport": "codex", "auth": unsupported,
                                          "models": {"gpt-codex": {}}}},
                "routes": {"codex": {"targets": [{"connection": "codex", "model": "gpt-codex"}]}},
            }))

    class NonHTTP:
        async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
            return {"id": "resp", "status": "completed", "output": []}

    monkeypatch.setitem(TRANSPORTS, "non-http", NonHTTP)
    non_http = Config(json.dumps({
        "connections": {"local": {"transport": "non-http", "models": {"model": {}}}},
        "routes": {"local": {"targets": [{"connection": "local", "model": "model"}]}},
    }))
    assert non_http.spec.connections["local"].base_url is None

    with pytest.raises(ValueError, match="requires an upstream base URL"):
        Config(json.dumps({
            "connections": {"native": {"transport": "responses", "models": {"model": {}}}},
            "routes": {"native": {"targets": [{"connection": "native", "model": "model"}]}},
        }))
