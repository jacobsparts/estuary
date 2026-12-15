"""Boundary between the gateway's Responses API and upstream protocols."""
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
import sqlite3
from typing import Any, Literal, Protocol, TypeAlias, TypeVar

TRANSPORT_API_VERSION = 1

JSONObj: TypeAlias = dict[str, Any]
Catalog: TypeAlias = dict[str, dict[str, int]]  # Model ID -> known context/input/output token limits
PublishEvent: TypeAlias = Callable[[str, JSONObj], Awaitable[None]]

class Account(Protocol):
    """Opaque upstream account identity. Authentication material is transport-specific."""

    @property
    def id(self) -> str: ...

A = TypeVar("A", bound=Account)

def priority(eligible: tuple[A, ...], last_attempted_id: str | None) -> A:
    return eligible[0]

def round_robin(eligible: tuple[A, ...], last_attempted_id: str | None) -> A:
    for index, account in enumerate(eligible):
        if account.id == last_attempted_id:
            return eligible[(index + 1) % len(eligible)]
    return eligible[0]

class ProjectionError(ValueError):
    """Client input cannot be represented. Reject before I/O without fallback."""

class ProtocolError(ValueError):
    """Upstream output is malformed, truncated, or exceeds its byte limit."""

class StreamFailure(ProtocolError):
    """Upstream reported a structured error; body carries its error envelope."""

    def __init__(self, body: JSONObj):
        super().__init__("upstream stream reported an error")
        self.body = body

class AttemptFailure(Exception):
    """Transport-classified failure. The gateway never infers retry policy from HTTP status."""

    def __init__(self, kind: str, message: str, *, status: int = 502, client_status: int = 502,
                 diagnostics: Any = None, cooldown: float | None = None, retryable: bool = False):
        super().__init__(message)
        self.kind = kind
        self.status = status
        self.client_status = client_status
        self.diagnostics = diagnostics
        self.cooldown = cooldown
        self.retryable = retryable

@dataclass(frozen=True)
class ProviderAction:
    """One safe, operator-invoked provider action exposed through the generic console."""

    name: str
    label: str
    description: str
    destructive: bool = False
    refresh: bool = False

class CachedProviderTransport(Protocol):
    """Safe local snapshot for Operations. Must not perform upstream I/O."""

    def cached_provider(self, account: Account) -> tuple[JSONObj, list[ProviderAction]] | None: ...

@dataclass(frozen=True)
class AccountCheckbox:
    name: str
    label: str
    description: str
    checked: bool

class AccountSettingsTransport(Protocol):
    """Optional local, transport-owned account preferences."""

    def account_checkboxes(self, account: Account) -> tuple[AccountCheckbox, ...]: ...

    async def set_account_checkbox(self, account: Account, *, name: str, checked: bool) -> None: ...

@dataclass(frozen=True)
class Capabilities:
    """Optional transport features validated by configuration and exposed to operators."""

    auth: tuple[str, ...] = ("none", "api_key")
    proxy: bool = True
    # Whether configuration must provide an HTTP base URL. Fixed-endpoint and
    # non-HTTP transports own their destination and therefore default to False.
    base_url: bool = False
    http: bool = False
    catalog: bool = False
    quota: bool = False
    managed: bool = False
    # Provider windows are observations only: they never gate admission or routing.
    availability: bool = False

@dataclass(frozen=True)
class Upstream:
    """Read-only connection options needed for one inference attempt."""

    base_url: str
    max_bytes: int

class HTTP(Protocol):
    """An httpx.AsyncClient-compatible service selected for the account (Direct or proxy)."""

    async def send(self, request: Any, *, stream: bool = False) -> Any: ...

@dataclass(frozen=True)
class Services:
    """Optional attempt services. Diagnostics never include authentication data."""

    http: HTTP | None = None
    submitted: Callable[[JSONObj], None] | None = None
    received: Callable[[int, Mapping[str, str]], None] | None = None
    observed: Callable[[Any], None] | None = None
    availability: Callable[[list[JSONObj]], None] | None = None
    health: Callable[[str], None] | None = None
    blocked: Callable[[float | None], None] | None = None

Roster: TypeAlias = Callable[[], Mapping[str, tuple[tuple[Account, Upstream, Services], ...]]]

class BackgroundTransport(Protocol):
    """Optional background work; shutdown must cancel and join any tasks created here."""

    def start_background(self, rosters: Roster) -> None: ...

class Transport(Protocol):
    """Protocol adapter. One instance is created and owned by each gateway application."""

    async def infer(self, body: JSONObj, model: str, upstream: Upstream, account: Account | None,
                    stream: bool, deadline: float, publish: PublishEvent | None,
                    services: Services) -> JSONObj:
        """Execute one attempt and return a terminal Responses object."""
        ...

class ManagedTransport(Transport, Protocol):
    """Optional application lifecycle and provider-owned discovery extensions."""

    capabilities: Capabilities

    async def startup(self, database: sqlite3.Connection) -> None: ...
    async def shutdown(self) -> None: ...

    async def catalog(self, upstream: Upstream, account: Account | None,
                      services: Services) -> Catalog: ...
    async def quota(self, upstream: Upstream, account: Account | None,
                    services: Services, path: str) -> list[JSONObj]: ...

    def response_quota(self, headers: Mapping[str, str], model: str,
                       observed: float) -> list[tuple[str, int, float | None]]: ...

InteractionKind: TypeAlias = Literal["text", "link", "code", "input", "wait"]

@dataclass(frozen=True)
class Interaction:
    """One safe operator step. Never include credentials or executable content."""

    kind: InteractionKind
    message: str
    url: str | None = None
    code: str | None = None
    label: str | None = None
    ttl_s: float = 300

class ManagedAccountTransport(Transport, Protocol):
    """Optional provider-owned enrollment, private persistence, inspection and removal."""

    capabilities: Capabilities

    async def startup(self, database: sqlite3.Connection) -> None: ...

    async def enroll(self, upstream: Upstream, account: Account, services: Services, *,
                     interaction_id: str, reconnect: bool) -> Interaction: ...
    async def continue_enrollment(self, upstream: Upstream, account: Account, services: Services, *,
                                  interaction_id: str, value: str | None) -> Interaction | None: ...
    async def cancel_enrollment(self, upstream: Upstream, account: Account, services: Services, *,
                                interaction_id: str) -> None: ...
    async def inspect(self, upstream: Upstream, account: Account, services: Services) -> JSONObj: ...
    async def remove(self, upstream: Upstream, account: Account, services: Services) -> None: ...

class CredentialSelectingTransport(Transport, Protocol):
    """Optional extension for adapters that define their own credential selectors."""

    @property
    def selection_strategies(self) -> Mapping[str, Callable[[tuple[Account, ...], str | None], Account]]: ...
class ProviderActionTransport(Transport, Protocol):
    """Optional operator-invoked provider actions."""

    async def actions(self, upstream: Upstream, account: Account,
                      services: Services) -> list[ProviderAction]: ...

    async def perform_action(self, upstream: Upstream, account: Account, services: Services, *,
                             name: str) -> JSONObj: ...
