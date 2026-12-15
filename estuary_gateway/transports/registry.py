"""Built-in and installed upstream transports."""
from importlib.metadata import EntryPoint, entry_points
from pkgutil import iter_modules
import inspect
import re

from .chat import Chat
from .. import plugins
from .contract import TRANSPORT_API_VERSION, Capabilities, Transport, priority
from .responses import Responses

def _validate_plugin(cls):
    if not inspect.isclass(cls) or inspect.isabstract(cls):
        raise TypeError("expected a concrete transport class")
    version = getattr(cls, "transport_api_version", None)
    if type(version) is not int or version != TRANSPORT_API_VERSION:
        raise ValueError(f"transport_api_version must be {TRANSPORT_API_VERSION}, got {version!r}")
    inspect.signature(cls).bind()
    infer = getattr(cls, "infer", None)
    if not inspect.iscoroutinefunction(infer) or infer is Transport.infer:
        raise TypeError("expected an async infer method")
    inspect.signature(infer).bind(*([None] * 9))
    caps = getattr(cls, "capabilities", Capabilities())
    if not isinstance(caps, Capabilities) or not caps.auth or not set(caps.auth) <= {"none", "api_key", "managed"}:
        raise TypeError("invalid transport capabilities")
    if caps.managed != ("managed" in caps.auth):
        raise ValueError("managed capability must match managed authentication")
    required = []
    if caps.catalog:
        required.append("catalog")
    if caps.quota:
        required.append("quota")
    if caps.managed:
        required.extend(("enroll", "continue_enrollment", "cancel_enrollment", "inspect", "remove"))
    for method in required:
        if not inspect.iscoroutinefunction(getattr(cls, method, None)):
            raise TypeError(f"missing async {method} method")


def _discover():
    registry = {"responses": Responses, "chat": Chat}
    group = "estuary.transports"
    bundled = [EntryPoint(info.name, f"{plugins.__name__}.{info.name}.transport:Plugin", group)
               for info in iter_modules(plugins.__path__) if info.ispkg]
    for entry in sorted([*bundled, *entry_points(group=group)], key=lambda item: item.name):
        name = entry.name
        if not re.fullmatch(r"[a-z][a-z0-9_-]*", name):
            raise ValueError(f"Invalid transport name: {name!r}")
        if name in registry:
            raise ValueError(f"Duplicate transport name: {name!r} ({entry.value})")
        try:
            cls = entry.load()
            _validate_plugin(cls)
        except Exception as exc:
            raise RuntimeError(f"Cannot load transport {name!r} ({entry.value}): {exc}") from exc
        registry[name] = cls
    return registry


TRANSPORTS: dict[str, type[Transport]] = _discover()

def build(transport):
    registered = TRANSPORTS[transport]
    if not isinstance(registered, type):
        raise TypeError("registered transports must be classes")
    return registered()

def capabilities(transport):
    value = getattr(TRANSPORTS[transport], "capabilities", None)
    if not isinstance(value, Capabilities):
        value = Capabilities()
    return {"auth": list(value.auth), "proxy": value.proxy, "base_url": value.base_url, "http": value.http,
            "catalog": value.catalog, "quota": value.quota, "managed": value.managed,
            "availability": value.availability}

def selectors(transport):
    adapter = TRANSPORTS[transport]
    strategies = {**getattr(adapter, "async_selection_strategies", {}),
                  **getattr(adapter, "selection_strategies", {})}
    return strategies or {"priority": priority}
