import asyncio
import json
import time

import httpx
import pytest

from estuary_gateway.plugins.codex.transport import header_windows, stream_windows, usage_windows
from estuary_gateway.transports.contract import ProtocolError, Services, Upstream
from .test_codex_transport import ACCOUNT, UPSTREAM, enrolled, response_stream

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

def test_codex_manual_refresh_authenticates_usage_and_never_treats_429_as_quota():
    async def run():
        reset = time.time() + 3600
        requests = []

        def handler(request):
            if request.url.path == "/oauth/token":
                from .test_codex_transport import enrollment_handler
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
                    from .test_codex_transport import enrollment_handler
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
                from .test_codex_transport import enrollment_handler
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
