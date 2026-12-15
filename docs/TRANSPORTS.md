# Upstream transport contract

A transport translates between Estuary’s client-facing Responses API and one
upstream inference protocol. Select it by name in each connection’s `transport`
setting. Adding a transport does not add a client API endpoint.

Implement the `Transport` protocol in
[`contract.py`](../estuary_gateway/transports/contract.py). Use a single module
like `responses.py` or `chat.py`, or a subpackage for a larger implementation.
Each gateway application owns one instance per registered transport. Keep
per-request state local: one instance handles concurrent attempts.

## Bundled plugins

Each package at `estuary_gateway/plugins/<name>/` with an `__init__.py`
exports `Plugin` from `transport.py`. The directory name is the transport
name. Bundled and external transports share API validation, lifecycle and
duplicate-name checks. Both run as trusted code. The gateway wheel includes
these packages and their individual `README.md` files automatically.

Keep provider tests and development utilities under the package’s `tests/`
and `scripts/` directories. Before removing a plugin, remove its managed
accounts and connections. Delete its package directory, then restart from
source or rebuild and reinstall the wheel. Unknown transports are rejected
during configuration validation.

## External packages

Install only trusted packages. Entry points run in the gateway process with
access to its credentials, database and network, even for unused transports.
Discovery runs at import before configuration validation. Restart to pick up
changes. No Estuary source edits or additional configuration keys are needed.

Create these two files in a separate directory. This example returns an empty
completed response without contacting an upstream.

`pyproject.toml`:

```toml
[build-system]
requires = ["setuptools>=64"]
build-backend = "setuptools.build_meta"

[project]
name = "estuary-example"
version = "0.1.0"
dependencies = ["estuary-gateway>=0.1,<0.2"]

[project.entry-points."estuary.transports"]
example = "estuary_example:Example"
```

`estuary_example.py`:

```python
from uuid import uuid4
from estuary_gateway.transports.contract import Capabilities

class Example:
    transport_api_version = 1
    capabilities = Capabilities(auth=("none",), proxy=False)

    async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
        result = {"id": "resp_" + uuid4().hex, "object": "response",
                  "model": model, "status": "completed", "output": []}
        if publish is not None:
            await publish("response.completed", {"type": "response.completed", "response": result})
        return result
```

From the Estuary checkout, install into the service environment:

```sh
uv pip install --python .venv/bin/python -e /path/to/estuary-example
sudo -n systemctl restart estuary-gateway
```

Select `example` under Configuration → Connections, or set `"transport":
"example"` and `"auth": "none"`. Remove dependent connections before uninstalling
the package. Include plugins in deployment installs if syncing a locked environment.

### Transport API v1

Use a unique lower-case entry point name matching `[a-z][a-z0-9_-]*`.
Names including built-ins cannot be overridden. The entry point exports a
concrete no-argument class with an async instance method `infer` and a literal
`transport_api_version = 1`. Pin the version implemented, not the running
host's `TRANSPORT_API_VERSION`. Import errors, invalid registrations and
incompatible versions fail startup. Declare capabilities and selectors as
class attributes. Keep resource allocation in `startup`, not module scope.

The public surface is `estuary_gateway.transports.contract` (types, hooks,
errors and selectors), `http.execute`, `http.get_json`, `http.catalog_limits`,
`http.cooldown`, `http.error_body`, `http.failure`, `responses.read_stream`,
`wire.dump`, `wire.loads`, `wire.frames`, `wire.read_body` and `wire.object_json` under `estuary_gateway.transports`.
Gateway internals, built-in adapter implementations and database schemas are not
plugin APIs. Namespace private SQLite tables by transport. Breaking changes
to this surface require a new API version.

## Required transport

```python
async def infer(body, model, upstream, account, stream, deadline, publish, services):
    """Execute one attempt and return a terminal Responses object."""
```

The gateway copies the client body before calling `infer`. `upstream` provides
`base_url` and `max_bytes`; `account` is opaque except for its `id`; `deadline`
is a loop deadline; `publish` is present only when the client receives SSE.
Return a terminal Responses object with status `completed` or `incomplete`.
Raise `ProjectionError` before submission when the input cannot be represented;
the gateway returns 400 without fallback.

`Services` contains the optional attempt hooks:

| Member | Contract |
| --- | --- |
| `http` | An `httpx.AsyncClient`-compatible `send()` service selected for the account. It uses Direct or that account’s configured proxy. |
| `submitted(payload)` | Record the exact upstream payload before I/O. Call at most once. |
| `received(status, headers)` | Observe response headers as soon as they arrive. |
| `observed(raw)` | Record the decoded upstream payload after successful consumption. |
| `availability(rows)` | Cache safe provider display windows. Never gates admission or route scoring. |
| `health(status)` | Cache authenticated or invalid provider health. |
| `blocked(deadline)` | Record an explicit exhaustion deadline, or `None` when the transport has no signal. |

`http.py` provides `execute()` and `get_json()` for transports that use HTTP.
`execute()` always asks the HTTP service to return after headers and consumes
bounded bodies itself, so credential classification does not wait for a stalled
error body. Transports that do not use HTTP can ignore `services.http` and
still use the remaining hooks.

## Failure classification

Raise `AttemptFailure` for an upstream failure. The gateway decides retry,
failover, cooldown, and client handling from its classification; it does not
infer retry policy from an HTTP status.

| Field | Contract |
| --- | --- |
| `kind` | `rejection`, `target_failure`, or `credential_unavailable`. |
| `message` | Sanitized client-safe text. Never include provider error text or credentials. |
| `status` | Diagnostic upstream status, if any. |
| `client_status` | Status exposed to the client after classification. |
| `diagnostics` | Private diagnostics. A classified failure is not stored as an observed raw payload. |
| `cooldown` | Optional explicit cooldown in seconds. |
| `retryable` | Whether route/target retry may continue when client output has not started. |

`credential_unavailable` applies only to an attempted account. The gateway
locks that credential, applies its cooldown, and may select another eligible
account in the same dispatch. Once `publish` has been called, failure ends the
client stream rather than switching providers. Cancellation must propagate.

Use `ProtocolError` for malformed, oversized, or truncated output. The shared
HTTP helper converts its transport errors and structured stream errors to
classified `AttemptFailure` values.

## Optional extensions

Declare optional features with `Capabilities`:

```python
capabilities = Capabilities(
    auth=("none", "api_key", "managed"),
    proxy=True,
    base_url=True,
    http=True,
    catalog=True,
    quota=True,
    managed=True,
    availability=True,
)
```

Configuration rejects unsupported authentication, catalog polling, quota
polling, and credential proxies. The operator console hides or disables the
corresponding controls. The defaults are `auth=("none", "api_key")`, `proxy=True`, `base_url=False`,
and all provider operations disabled. Set `base_url=True` only when the
transport appends paths to an operator-configured HTTP origin. Fixed-endpoint
and non-HTTP transports leave it disabled, so configuration and the operator UI
do not require a dummy URL. `proxy=True` permits both Direct and configured
credential proxies; it does not make a proxy mandatory. Every provider operation
for an account receives the shared HTTP client selected by that account.

| Member | Contract |
| --- | --- |
| `startup(database)` / `shutdown()` | Application lifecycle hooks awaited once per gateway instance. `startup` receives the shared SQLite connection. |
| `catalog(upstream, account, services)` | Return the complete authoritative mapping from model IDs to known positive integer token limits (`context`, `input`, `output`); use an empty mapping for a model with no known limits and raise on incomplete discovery. |
| `quota(upstream, account, services, path)` | Return normalized quota buckets. |
| `response_quota(headers, model, observed)` | Return `(model, remaining, reset)` rows from response headers. |
| `selection_strategies` | Optional mapping of strategy name to synchronous credential selector. |
| `enroll(upstream, account, services, *, interaction_id, reconnect)` | Start or restart provider enrollment and return one `Interaction`. |
| `continue_enrollment(upstream, account, services, *, interaction_id, value)` | Return the next `Interaction`, or `None` when enrollment is complete. |
| `cancel_enrollment(upstream, account, services, *, interaction_id)` | Cancel provider enrollment and release transient state. |
| `inspect(upstream, account, services)` | Return safe, displayable account details; never return secrets. |
| `remove(upstream, account, services)` | Delete transport-private account state before Estuary removes its roster row. |
| `start_background(rosters)` | Optional synchronous hook after adapter startup. The callback returns current enabled `(account, upstream, services)` tuples grouped by connection; reacquire it for new work after sleeping. The adapter owns scheduling and must cancel and join its tasks in `shutdown()`. |

Managed transports may expose local account preferences through `account_checkboxes(account)` and `set_account_checkbox(account, *, name, checked)`. The console renders those preferences in Configuration and saves them independently of connection drafts.

Transports may additionally expose generic operator actions with `actions(upstream, account, services)` and `perform_action(upstream, account, services, *, name)`. Estuary validates and renders action metadata without provider branches; only the adapter knows action names or semantics. Actions are authenticated operator operations and may be marked destructive. Read-only refresh actions must not trigger destructive operations.

`availability` indicates that a transport provides provider observations. Availability window percentages are safe display data only: they must not be converted into admission caps or routing weights. The separate `blocked(deadline)` signal is transport-defined and may exclude an account until that deadline; invalid `health(status)` also excludes it. Omitted signals preserve current state, while reconnect and deadline expiry recover admission. Operator refresh actions use the selected account’s HTTP service independently of inference admission. A provider 429 is a temporary failure and must never create or imply an exhausted window.

Managed-account inspection may return a generic `expirations` list containing `label`, `state`, `expires_at`, and `expired`. Set `available: true` for unexpired items to show in the compact list. Return only currently available actions and revalidate before execution. The operator console renders these values without provider-specific branches.

When a transport declares no selectors, Estuary supplies `priority`. Synchronous selectors take
`(ordered_eligible_accounts, last_attempted_id)` and return one supplied
account. The gateway applies quota checks, cooldowns, and dispatch exclusions
before calling the selector. Synchronous selectors are free of I/O. An adapter can also expose `async_selection_strategies`, mapping strategy names to methods taking `(account, upstream, services)` entries and the `single` keyword (whether the configured enabled pool has one account). These methods may refresh provider state and return a supplied account or `None`. The gateway bounds the call by the target deadline and rechecks eligibility after it returns. The first registered strategy is the default.

### Managed accounts

`Interaction` describes one operator step. Its `kind` is `text`, `link`, `code`,
`input`, or `wait`; `message` is required, `ttl_s` must be 1–900 seconds, and
only the relevant `url`, `code`, or `label` field is exposed. Estuary binds the
interaction ID to the authenticated operator session and cancels it on expiry,
logout, or explicit cancellation.

Set `auth=("managed",)` and `managed=True` only when the transport implements
all five managed-account methods above. Estuary persists the stable account ID,
connection membership, label, order, enabled state, proxy, fixed local quotas, and multiple credential-wide/model rolling request rules. The
transport persists credentials and provider state privately, using the SQLite
connection supplied to `startup`. Enrollment interactions are session-bound;
the transport must never include credentials or executable content in an
`Interaction` or inspection result. An account is disabled until enrollment
returns `None` from `continue_enrollment`. Disabled and incomplete accounts
must never be selected for inference. Rolling limits charge only at upstream
submission and persist independently of transport-private credentials and request
logs. Removal calls `remove` before deleting
the Estuary roster row, and a connection with managed accounts cannot be
deleted or switched to another transport until those accounts are removed.

## Built-in HTTP transports

`responses.py` and `chat.py` own their provider paths, headers, payload
projection, response translation, catalog parsing, quota parsing, and response
quota headers. They use the shared HTTP execution and parsing helpers. Provider
error text is never exposed to clients, and classified failures are not stored
as observed raw payloads.

Test request projection, complete and streaming output, classified failures,
credential failover, optional capabilities, and invalid upstream output with
synthetic fixtures. A non-HTTP fixture should verify that it can classify a
credential failure and fail over without using `services.http`.
