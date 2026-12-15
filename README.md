# Estuary Gateway

Estuary gives applications one Responses API for multiple inference providers. A client requests a route such as `demo`. You decide which upstream models can serve it, which credentials to use and when to try another provider.

The operator console and API share one listener (default `127.0.0.1:8781`). The console manages connections, routes, keys and quotas and shows the attempts behind each request.

## Get started

1. [Install Estuary](docs/INSTALL.md) and claim the operator account.
2. [Connect a provider and send a request](docs/USAGE.md). You'll need access to an upstream model; Estuary doesn't host models itself.
3. [Run and troubleshoot the gateway](docs/OPERATIONS.md), including backups and credential rotation.

Clients use `GET /v1/models` and `POST /v1/responses` with an Estuary bearer key. Chat Completions is an **upstream** option, not a client endpoint.

## Reference

- [Configuration](docs/CONFIGURATION.md) — connections, routing, failover, model discovery and quotas
- [Codex accounts](docs/CODEX.md) — enrollment, provider usage and reset credits
- [Operator credential API](docs/OPERATOR-API.md) — managing credentials programmatically
- [Architecture](docs/ARCHITECTURE.md) — request lifecycle, persistence and process boundaries
- [Transport plugins](docs/TRANSPORTS.md) — installing and implementing external transports
