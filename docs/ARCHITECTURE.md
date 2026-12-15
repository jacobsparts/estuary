# How Estuary works

Estuary runs as one asynchronous Python process. Uvicorn serves the Starlette gateway and the browser console on the same host and port. The console uses the operator API, not the inference API.

```text
Application → bearer key → /v1/models or /v1/responses
                                          │
                                    route resolution
                                          │
                               connection + model target
                                          │
                               credential and proxy choice
                                          │
                                     transport → provider

Operator → session cookie → console and operator API
                                      │
                               JSON config + SQLite
```

## From a model name to a response

1. The [gateway](../estuary_gateway/gateway.py) checks the client key. `GET /v1/models` lists published models. `POST /v1/responses` resolves the requested model name. An exact route wins. A direct `connection/model` request can select a single target without publishing a route. On-demand routing can persist a new priority route for a configured model ID.
2. The router checks connection and model capacity and credential eligibility. Priority routes follow target order. Auto routes score eligible targets using available cost, latency and success measurements. Quotas constrain eligibility, not score.
3. The transport supplies the credential selection strategy. The gateway selects an eligible account and supplies services for that attempt, including an HTTP client configured for the account's proxy when applicable. Anonymous connections do not use an account.
4. The adapter translates the request, communicates with its upstream and returns a Responses object. It can also publish events to a streaming client. Upstream streaming is independent of client streaming: Codex consumes SSE even when the client wants one JSON response.
5. The gateway records the request and its individual attempts. The `X-Request-ID` response header connects client observations to **Requests** in the console.

A target dispatch can try another eligible credential after a 429 before client output. It does not reuse the same credential within that dispatch. Configured retries can start a new dispatch. The route deadline bounds the whole operation. After client output starts, switching providers would splice two responses together, so fallback stops. See [routing and retry rules](CONFIGURATION.md#route-selection-deadlines-and-retries).

## What persists

| Location | Contents |
| --- | --- |
| [JSON configuration](../estuary_gateway/config.py) | Connections, models, proxies, routes and gateway settings. UI edits and automatically created routes update this file. |
| [SQLite](../estuary_gateway/state.py) | Operator authentication and sessions, client key hashes, ordered upstream credentials, quota state, request and attempt history, and transport-owned data. |
| Process memory | Active requests, concurrency accounting, HTTP clients, adapter instances and background tasks. |

The UI and gateway share the running configuration. `SIGHUP` reloads configuration from disk, not installed Python modules. Concurrency accounting is process-local; multiple workers sharing the database would not share those limits. Keep the JSON and SQLite state together when [backing up](OPERATIONS.md#back-up-and-restore).

## Transport lifecycle

The [registry](../estuary_gateway/transports/__init__.py) combines `responses`, `chat` and `codex` with installed `estuary.transports` entry points before validating configuration. Each application owns one instance per registered transport, shared across connections and concurrent requests.

The gateway invokes optional startup hooks with database access and runs background work alongside inference. This can involve network activity even without client traffic: Codex checks the published client version at startup. Shutdown stops background tasks and invokes adapter cleanup hooks. Plugins run with the process's permissions, not in a sandbox.

The [transport contract](TRANSPORTS.md) describes inference, optional capabilities and provider actions. The [operator UI](../ui/app.js) uses transport metadata to offer supported settings and actions. The client API remains Responses-only regardless of the upstream protocol.
