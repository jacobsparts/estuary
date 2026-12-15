import asyncio
from importlib.metadata import EntryPoint
import json
from pathlib import Path

import httpx
import pytest

from estuary_gateway.transports import registry as transports
from estuary_gateway.credentials import digest
from estuary_gateway.gateway import Gateway

def test_external_plugin(tmp_path, monkeypatch):
    docs = (Path(__file__).parents[1] / "docs/TRANSPORTS.md").read_text()
    example = docs.split("```python\n", 1)[1].split("```", 1)[0]
    (tmp_path / "estuary_example.py").write_text(example + """
    async def startup(self, database):
        self.started = True

    async def shutdown(self):
        self.started = False
""")
    metadata = tmp_path / "estuary_example-0.1.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text("Name: estuary-example\nVersion: 0.1\n")
    (metadata / "entry_points.txt").write_text("[estuary.transports]\nexample = estuary_example:Example\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    plugin = transports._discover()["example"]
    monkeypatch.setitem(transports.TRANSPORTS, "example", plugin)
    assert transports.capabilities("example")["auth"] == ["none"]
    config = json.loads((Path(__file__).parents[1] / "example.json").read_text())
    connection = config["connections"]["native"]
    connection.pop("base_url")
    connection["transport"] = "example"
    config["routes"]["demo"]["targets"] = config["routes"]["demo"]["targets"][:1]
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config))

    async def run():
        gw = Gateway(path, tmp_path / "gateway.sqlite")
        with gw.store.db:
            gw.store.db.execute("INSERT INTO client_credentials (id,label,token_hash) VALUES (?,?,?)",
                                ("test", "Test", digest("test-client")))
        async with gw.lifespan(gw.app):
            adapter = gw.adapter("example")
            assert adapter.started and isinstance(adapter, plugin)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gw.app),
                                         base_url="http://test") as client:
                response = await client.post("/v1/responses", json={"model": "demo", "input": "Hi"},
                                             headers={"Authorization": "Bearer test-client"})
                assert response.status_code == 200
                assert response.json()["status"] == "completed"
        assert not adapter.started

    asyncio.run(run())

def test_non_http_transport_without_base_url(monkeypatch):
    from estuary_gateway.config import Config
    from estuary_gateway.transports.registry import TRANSPORTS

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


def test_no_bundled_plugins(monkeypatch):
    monkeypatch.setattr(transports.plugins, "__path__", [])
    monkeypatch.setattr(transports, "entry_points", lambda group: [])
    assert set(transports._discover()) == {"responses", "chat"}


class Invalid:
    transport_api_version = 1

class Incompatible:
    transport_api_version = 2

@pytest.mark.parametrize("name, target, message", [
    ("responses", "Invalid", "Duplicate transport"),
    ("invalid.name", "Invalid", "Invalid transport name"),
    ("external", "Invalid", "async infer"),
    ("external", "Incompatible", "transport_api_version"),
    ("external", "Missing", "Missing"),
    ("external", "test_external_plugin", "concrete transport class"),
])
def test_registration_errors(monkeypatch, name, target, message):
    entry = EntryPoint(name, f"{__name__}:{target}", "estuary.transports")
    monkeypatch.setattr(transports, "entry_points", lambda group: [entry])
    with pytest.raises((RuntimeError, ValueError), match=message):
        transports._discover()
