import asyncio
import json
import time

import httpx
import pytest

from estuary_gateway.config import Config, Credential
from estuary_gateway.state import Routing, Store
from estuary_gateway.transports.codex import header_windows, stream_windows, usage_windows
from estuary_gateway.transports.contract import ProtocolError, Services, Upstream
from tests.test_codex_transport import ACCOUNT, UPSTREAM, enrolled, response_stream

def test_usage_headers_and_stream_normalize_multiple_windows():
    reset = time.time() + 600
    usage = {
        "rate_limit": {
            "primary_window": {"used_percent": 25, "reset_at": reset, "limit_window_seconds": 18000},
            "secondary_window": {"used_percent": 75, "reset_at": reset + 100, "limit_window_seconds": 604800},
        },
        "additional_rate_limits": [{"metered_feature": "reviews", "rate_limit": {
            "primary_window": {"used_percent": 5, "reset_at": reset, "limit_window_seconds": 3600},
        }}],
    }
    assert usage_windows(usage) == [
        {"bucket": "codex_primary", "used_percent": 25.0, "reset": reset, "window_s": 18000.0},
        {"bucket": "codex_secondary", "used_percent": 75.0, "reset": reset + 100, "window_s": 604800.0},
        {"bucket": "reviews_primary", "used_percent": 5.0, "reset": reset, "window_s": 3600.0},
    ]
    assert usage_windows({"rate_limit": {"primary_window": {"used_percent": 101}}}) == []
    assert header_windows({"x-codex-primary-used-percent": "40", "x-codex-primary-window-minutes": "300",
                           "x-codex-primary-reset-at": str(reset)}) == [
        {"bucket": "codex_primary", "used_percent": 40.0, "reset": reset, "window_s": 18000.0}]
    assert stream_windows({"metered_limit_name": "codex", "rate_limits": {
        "primary": {"used_percent": 10, "reset_at": reset, "window_minutes": 60},
        "secondary": {"used_percent": 20, "reset_at": reset, "window_minutes": 10080},
    }}) == [
        {"bucket": "codex_primary", "used_percent": 10.0, "reset": reset, "window_s": 3600.0},
        {"bucket": "codex_secondary", "used_percent": 20.0, "reset": reset, "window_s": 604800.0},
    ]

def test_store_keeps_observation_age_and_expires_at_natural_reset():
    store = Store(":memory:")
    try:
        now = time.time()
        store.observe_availability("account", [
            {"bucket": "short", "used_percent": 50, "reset": now + 5, "window_s": 300},
            {"bucket": "long", "used_percent": 100, "reset": now + 50, "window_s": 3600},
            {"bucket": "unsafe", "used_percent": 101, "reset": now + 50, "window_s": 3600},
        ], now)
        assert [row["bucket"] for row in store.availability("account", now + 4)] == ["short", "long"]
        assert store.availability("account", now + 4)[0]["observed"] == now
        assert [row["bucket"] for row in store.availability("account", now + 6)] == ["long"]
        store.observe_health("account", "authenticated", now)
        assert store.health("account") == {"status": "authenticated", "observed": now, "blocked_until": None}
        store.forget_availability("account")
        assert store.availability("account", now) == [] and store.health("account") is None
    finally:
        store.db.close()

def test_provider_health_and_explicit_blocked_until_gate_admission_and_recover():
    store = Store(":memory:")
    try:
        now = time.time()
        routing = Routing(store)
        config = Config(json.dumps({
            "connections": {"native": {"base_url": "https://upstream.test", "transport": "responses",
                                       "auth": "api_key", "models": {"model": {"price_per_million": 1}}}},
            "routes": {"route": {"strategy": "priority",
                                "targets": [{"connection": "native", "model": "model"}]}},
        }))
        account = Credential("account", "Account", "secret", None, None, {})
        config = Config(config.text, {"native": (account,)})
        assert [reason for _, _, reason in routing.credential_options(config, ("native", "model"), now)] == [None]

        store.observe_blocked(account.id, now + 60, now)
        assert [reason for _, _, reason in routing.credential_options(config, ("native", "model"), now)] == [
            "provider_blocked"]
        assert routing.credential_skip(config, ("native", "model"), now) == (
            ["provider_blocked"], pytest.approx(now + 60, abs=1))
        assert routing.credential_skip(config, ("native", "model"), now + 61) == ([], 0)

        store.observe_health(account.id, "invalid", now + 62)
        assert routing.credential_skip(config, ("native", "model"), now + 62) == (["provider_invalid"], 0)

        store.observe_health(account.id, "authenticated", now + 63)
        assert routing.credential_skip(config, ("native", "model"), now + 63) == ([], 0)
    finally:
        store.db.close()

def test_partial_and_empty_snapshots_preserve_unrelated_windows_and_stale_is_ignored():
    store = Store(":memory:")
    try:
        now = time.time()
        store.observe_availability("account", [
            {"bucket": "primary", "used_percent": 10, "reset": now + 100, "window_s": 100},
            {"bucket": "secondary", "used_percent": 20, "reset": now + 200, "window_s": 200},
        ], now)
        store.observe_availability("account", [
            {"bucket": "primary", "used_percent": 30, "reset": now + 100, "window_s": 100},
        ], now + 1)
        assert [(row["bucket"], row["used_percent"], row["observed"]) for row in
                store.availability("account", now + 1)] == [
            ("primary", 30.0, now + 1), ("secondary", 20.0, now)]
        store.observe_availability("account", [], now + 2)
        assert [row["bucket"] for row in store.availability("account", now + 2)] == ["primary", "secondary"]
        store.observe_availability("account", [
            {"bucket": "secondary", "used_percent": 99, "reset": now + 200, "window_s": 200},
        ], now + 1)
        assert store.availability("account", now + 2)[1]["used_percent"] == 20.0
    finally:
        store.db.close()

def test_observations_do_not_change_admission_or_route_scores():
    store = Store(":memory:")
    try:
        routing = Routing(store)
        config = Config(json.dumps({
            "connections": {"native": {"base_url": "https://upstream.test", "transport": "responses",
                                       "models": {"model": {"price_per_million": 1}}}},
            "routes": {"route": {"strategy": "auto", "weights": {"cost": 1},
                                "targets": [{"connection": "native", "model": "model"}]}},
        }))
        before = routing.candidates(config, config.spec.routes["route"], 300, set(), {})
        store.observe_availability("account", [{"bucket": "primary", "used_percent": 100,
                                                "reset": time.time() + 100, "window_s": 100}], time.time())
        after = routing.candidates(config, config.spec.routes["route"], 300, set(), {})
        assert before == after
        assert after[0]["score"] == 0.5 and "quota" not in after[0]["skip"]
    finally:
        store.db.close()

def test_codex_manual_refresh_authenticates_usage_and_never_treats_429_as_quota():
    async def run():
        reset = time.time() + 3600
        requests = []

        def handler(request):
            if request.url.path == "/oauth/token":
                from tests.test_codex_transport import enrollment_handler
                return enrollment_handler()(request)
            requests.append(request)
            if request.url.path == "/backend-api/wham/usage":
                assert request.headers["authorization"].startswith("Bearer ")
                assert request.headers["chatgpt-account-id"] == "provider-one"
                return httpx.Response(200, json={"rate_limit": {
                    "primary_window": {"used_percent": 30, "reset_at": reset, "limit_window_seconds": 18000},
                    "secondary_window": {"used_percent": 60, "reset_at": reset, "limit_window_seconds": 604800},
                }})
            if request.url.path == "/backend-api/wham/rate-limit-reset-credits":
                return httpx.Response(200, json={"credits": []})
            raise AssertionError(request.url)

        adapter, database, http, _ = await enrolled(handler)
        windows, health = [], []
        services = Services(http, availability=windows.append, health=health.append)
        try:
            await adapter.inspect(UPSTREAM, ACCOUNT, services)
            await adapter.actions(UPSTREAM, ACCOUNT, services)
            assert not requests
            await adapter.perform_action(UPSTREAM, ACCOUNT, services, name="refresh_provider_data")
            assert len(windows) == 1 and len(windows[0]) == 2
            assert health == ["authenticated"]
            assert [(r.method, r.url.path) for r in requests] == [
                ("GET", "/backend-api/wham/usage"),
                ("GET", "/backend-api/wham/rate-limit-reset-credits"),
            ]

        finally:
            await http.aclose()
            database.close()

        async def temporary():
            def handler(request):
                if request.url.path == "/oauth/token":
                    from tests.test_codex_transport import enrollment_handler
                    return enrollment_handler()(request)
                return httpx.Response(429, json={"error": "limited"})

            adapter, database, http, _ = await enrolled(handler)
            windows, health = [], []
            try:
                with pytest.raises(ProtocolError, match="provider usage request failed"):
                    await adapter.perform_action(UPSTREAM, ACCOUNT, Services(
                        http, availability=windows.append, health=health.append), name="refresh_provider_data")
                assert windows == [] and health == []
            finally:
                await http.aclose()
                database.close()
        await temporary()
    asyncio.run(run())

def test_successful_stream_updates_windows_without_publishing_provider_event():
    async def run():
        reset = time.time() + 600
        final = json.loads(response_stream().split("data: ", 1)[1].split("\n\n", 1)[0])["response"]
        body = ("event: response.created\ndata: " + json.dumps({"type": "response.created", "response": final}) + "\n\n"
                "event: codex.rate_limits\ndata: " + json.dumps({"type": "codex.rate_limits", "rate_limits": {
                    "primary": {"used_percent": 80, "reset_at": reset, "window_minutes": 300}}}) + "\n\n"
                "event: response.completed\ndata: " + json.dumps({"type": "response.completed", "response": final}) + "\n\n")

        def handler(request):
            if request.url.path == "/oauth/token":
                from tests.test_codex_transport import enrollment_handler
                return enrollment_handler()(request)
            return httpx.Response(200, text=body, headers={
                "content-type": "text/event-stream", "x-codex-secondary-used-percent": "12",
                "x-codex-secondary-window-minutes": "10080", "x-codex-secondary-reset-at": str(reset)})

        adapter, database, http, _ = await enrolled(handler)
        windows, published = [], []

        async def publish(kind, event):
            published.append(kind)
        try:
            result = await adapter.infer({"input": "hi"}, "gpt-codex", UPSTREAM, ACCOUNT, True,
                                         asyncio.get_running_loop().time() + 10, publish,
                                         Services(http, availability=windows.append))
            assert result["id"] == "resp_codex"
            assert published == ["response.created", "response.completed"]
            assert windows == [
                [{"bucket": "codex_secondary", "used_percent": 12.0, "reset": reset, "window_s": 604800.0}],
                [{"bucket": "codex_primary", "used_percent": 80.0, "reset": reset, "window_s": 18000.0}],
            ]
        finally:
            await http.aclose()
            database.close()
    asyncio.run(run())
