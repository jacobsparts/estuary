# Estuary Gateway

Estuary gives your applications one place to call AI models: a Responses API
that routes each request across the providers and accounts you configure.

- Publish stable model names, then change providers without touching clients.
- Set target order, priorities, concurrency, quotas and failover rules.
- Use multiple credentials per provider, with per-credential proxies.
- Inspect every attempt in the built-in operator console.
- Add upstream protocols as separately installed transport plugins.

Clients use `GET /v1/models` and `POST /v1/responses` with an Estuary bearer
key. The console and inference API share one listener, loopback `127.0.0.1:8781`
by default. Estuary is a single Python process; it does not host models itself.

## Get started

1. [Install Estuary](docs/INSTALL.md) and claim the operator account.
2. [Connect a provider and make your first request](docs/USAGE.md) — you need
   access to an upstream model.
3. [Day-to-day operations](docs/OPERATIONS.md) — inspect requests, rotate keys,
   back up state and diagnose problems.

## Documentation

| Guide | What it covers |
| --- | --- |
| [Installation](docs/INSTALL.md) | First startup, operator enrollment, systemd and network exposure |
| [Usage](docs/USAGE.md) | Connections, public routes, client keys, JSON and streaming requests |
| [Operations](docs/OPERATIONS.md) | Request inspection, config reloads, credential rotation and backups |
| [Configuration](docs/CONFIGURATION.md) | Connections, routing, retries, model discovery and quotas |
| [Codex plugin](estuary_gateway/plugins/codex/README.md) | Installed by default; managed enrollment, provider usage and reset credits |
| [Operator credential API](docs/OPERATOR-API.md) | Managing credentials programmatically |
| [Architecture](docs/ARCHITECTURE.md) | Request lifecycle, persistence and process boundaries |
| [Transport plugins](docs/TRANSPORTS.md) | Installing and implementing bundled and external transports |

Chat Completions is an **upstream** option, not a client endpoint. Historical
planning and audit notes are in [docs/archive](docs/archive/README.md).
