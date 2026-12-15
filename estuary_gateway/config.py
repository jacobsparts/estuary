import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError, field_validator, model_validator

from .transports.registry import TRANSPORTS, capabilities, selectors

Name = Annotated[str, StringConstraints(min_length=1, max_length=256, strip_whitespace=False)]
Positive = Annotated[int, Field(gt=0)]
Seconds = Annotated[float, Field(gt=0, le=86400)]
Weight = Annotated[float, Field(ge=0, le=1e9)]


class Spec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False, hide_input_in_errors=True)


class Quota(Spec):
    requests: Positive
    window_s: Positive
    anchor_epoch: int = 0
    # Response-header scope is explicit because providers disagree about it.
    response_headers: bool = False


class RollingLimit(Spec):
    requests: Positive
    window_s: Positive

class Model(Spec):
    catalog_managed: bool = False
    concurrency: Positive = 4
    price_per_million: Weight | None = None
    context_limit: Positive | None = None
    input_limit: Positive | None = None
    output_limit: Positive | None = None


class Sync(Spec):
    enabled: bool = True
    path: str | None = None
    interval_s: Seconds = 60

    @model_validator(mode="after")
    def relative(self):
        if self.path is None and not self.enabled:
            return self
        if self.path is None or not re.fullmatch(r"/[A-Za-z0-9_./-]+", self.path) or ".." in self.path.split("/") or "//" in self.path:
            raise ValueError("sync path must be a simple path appended to base_url")
        return self


class Connection(Spec):
    base_url: str | None = None
    transport: str
    sort_order: Annotated[int, Field(ge=0, le=2**53 - 1)] = 0
    concurrency: Positive = 8
    force_stream: bool = False
    models: dict[Name, Model]
    catalog_polling: bool = False
    quota_sync: Sync | None = None
    auth: Literal["none", "api_key", "managed"] = "none"
    credential_selection: str | None = None

    @field_validator("transport")
    @classmethod
    def known_transport(cls, value: str) -> str:
        if value not in TRANSPORTS:
            raise ValueError("transport must be one of: " + ", ".join(TRANSPORTS))
        return value

    @model_validator(mode="after")
    def transport_capabilities(self):
        supported = capabilities(self.transport)
        if supported["base_url"] and self.base_url is None:
            raise ValueError(f"transport {self.transport} requires an upstream base URL")
        if self.auth not in supported["auth"]:
            raise ValueError(f"transport {self.transport} does not support {self.auth} authentication")
        if self.auth == "managed" and not supported["managed"]:
            raise ValueError(f"transport {self.transport} does not support managed authentication")
        if self.catalog_polling and not supported["catalog"]:
            raise ValueError(f"transport {self.transport} does not provide a catalog")
        if self.quota_sync is not None and not supported["quota"]:
            raise ValueError(f"transport {self.transport} does not provide quota polling")
        if self.credential_selection is None:
            self.credential_selection = next(iter(selectors(self.transport)))
        if self.credential_selection not in selectors(self.transport):
            raise ValueError("credential selection must be one of: " + ", ".join(selectors(self.transport)))
        return self


class Target(Spec):
    connection: Name
    model: Name

    @property
    def pair(self):
        return self.connection, self.model


class Weights(Spec):
    cost: Weight = 0
    latency: Weight = 1
    success: Weight = 1


class Route(Spec):
    strategy: Literal["priority", "auto"] = "priority"
    route_timeout_s: Seconds = 900
    target_timeout_s: Seconds = 300
    target_retry: Annotated[int, Field(ge=0)] = 0
    route_retry: Annotated[int, Field(ge=0)] = 1
    targets: Annotated[list[Target], Field(min_length=1)]
    weights: Weights = Field(default_factory=Weights)


class SpecFile(Spec):
    proxies: dict[Name, str] = Field(default_factory=dict)
    connections: dict[Name, Connection]
    routes: dict[Name, Route]
    on_demand_routes: bool = True
    retain_requests: Positive = 1000
    max_request_bytes: Positive = 16 * 1024 * 1024
    max_upstream_bytes: Positive = 32 * 1024 * 1024
    cooldown_s: Seconds = 2
    max_cooldown_s: Seconds = 3600

    @model_validator(mode="after")
    def cooldown_bounds(self):
        if self.cooldown_s > self.max_cooldown_s:
            raise ValueError("initial cooldown must not exceed maximum cooldown")
        return self

    @model_validator(mode="after")
    def references(self):
        for url in self.proxies.values():
            validate_url(url, proxy=True)
        for c in self.connections.values():
            if c.base_url is not None:
                validate_url(c.base_url)
        for r in self.routes.values():
            seen = set()
            if r.strategy == "auto" and not any(r.weights.model_dump().values()):
                raise ValueError("auto route needs a positive weight")
            for t in r.targets:
                if t.connection not in self.connections or t.model not in self.connections[t.connection].models:
                    raise ValueError("route target must name an explicitly configured connection and model")
                if t.pair in seen:
                    raise ValueError("duplicate route target")
                seen.add(t.pair)
        return self


def validate_url(value, proxy=False):
    try:
        url = httpx.URL(value)
    except (httpx.InvalidURL, ValueError):
        raise ValueError("invalid URL") from None
    schemes = {"http", "https", "socks5"} if proxy else {"http", "https"}
    if (url.scheme not in schemes or not url.host or "?" in value or "#" in value
            or (not proxy and url.userinfo) or (proxy and url.path not in {"", "/"})):
        if proxy:
            raise ValueError("proxy URL must use http://, https://, or socks5:// without a path, query, or fragment")
        raise ValueError("upstream base URL must use http:// or https:// without credentials, query, or fragment")


@dataclass(frozen=True)
class Credential:
    id: str
    label: str
    secret: str = field(repr=False)
    proxy: str | None
    quota: Quota | None
    model_quotas: dict[str, Quota]
    rolling_limits: list[RollingLimit] = field(default_factory=list)
    model_rolling_limits: dict[str, list[RollingLimit]] = field(default_factory=dict)
    enabled: bool = True
    managed: bool = False

    def public(self):
        return {"id": self.id, "label": self.label, "proxy": self.proxy, "enabled": self.enabled,
                "managed": self.managed,
                "quota": self.quota.model_dump() if self.quota else None,
                "model_quotas": {model: quota.model_dump() for model, quota in self.model_quotas.items()},
                "rolling_limits": [limit.model_dump() for limit in self.rolling_limits],
                "model_rolling_limits": {model: [limit.model_dump() for limit in limits]
                                         for model, limits in self.model_rolling_limits.items()}}


class Config:
    def __init__(self, text, upstream=None):
        try:
            self.spec = SpecFile.model_validate_json(text)
        except ValidationError as exc:
            raise ValueError("; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}"
                                       for e in exc.errors(include_input=False, include_context=False))) from None
        upstream = upstream or {}
        self.credentials = {
            name: tuple(row for row in upstream.get(name, ())
                        if row.managed == (self.spec.connections[name].auth == "managed"))
            for name in self.spec.connections}
        if any(row.proxy is not None and row.proxy not in self.spec.proxies
               for rows in self.credentials.values() for row in rows):
            raise ValueError("Unknown credential proxy. Select a saved proxy or Direct first.")
        for name, rows in self.credentials.items():
            if not capabilities(self.spec.connections[name].transport)["proxy"]:
                if any(row.proxy is not None for row in rows):
                    raise ValueError(f"transport {self.spec.connections[name].transport} does not support credential proxies")
        self.text = text

    def pool(self, name):
        if self.spec.connections[name].auth == "none":
            return ()
        return tuple(row for row in self.credentials[name] if row.enabled)

    def upstream_identity(self, name):
        conn = self.spec.connections[name]
        secret = (lambda row: row.secret) if conn.auth == "api_key" else (lambda row: None)
        return (httpx.URL(conn.base_url.rstrip("/")) if conn.base_url else None, conn.transport, conn.auth,
                tuple((row.id, secret(row), self.proxy_url(row)) for row in self.pool(name)))

    def proxy_url(self, credential):
        return self.spec.proxies.get(credential.proxy) if credential is not None else None


def atomic_save(path: Path, text):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".gateway-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name):
            os.unlink(name)
