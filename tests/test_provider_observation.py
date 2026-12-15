import json
import time

import pytest

from estuary_gateway.config import Config, Credential
from estuary_gateway.state import Routing, Store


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
