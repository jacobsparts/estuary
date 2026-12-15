# Estuary Gateway development roadmap

This tracks work after the initial implementation. The [README](../README.md#architecture) describes what is on disk today; the [feature inventory](omniroute-feature-inventory.md) records the requirements and tradeoffs. This is not a rollout plan.

## Shipped baseline

- Single-process async Python, JSON config with validated hot reload, and SQLite. No Redis. An API key protects the client API, which uses Responses for inference and lists public route names via `/v1/models`.
- Native Responses and strict Chat Completions upstreams. Priority and weighted routing, capacity-aware waiting, per-target timeouts and route time budgets, request-count quotas, fallback, and disconnect cancellation.
- Optional Vue operator UI with local assets, structured config editors, routing and request details, model tests, manual disables, and throttle resets.
- Installed on engine under systemd. All three configured upstreams passed JSON and SSE inference; broader provider behavior and production load remain unverified.

## P0 — Prove the inference contract

- [ ] **Build a small compatibility matrix.** With representative clients and both upstream transports, verify plain responses, tool calls/results, explicit options and omitted defaults, forced upstream streaming, and client SSE. For audio, passthrough is sufficient; client playback testing is not required. Capture sanitized fixtures for regressions.
- [ ] **Exercise the failure boundaries.** Verify request errors stop immediately; pre-output 429s, timeouts and transport failures try eligible alternatives; post-output failures end the stream; disconnects stop further upstream work. Check what real clients see for each case, not just internal status codes.

## P1 — Iterate on the operator console

- [x] **Restore operator login with secure first-use setup.** Implemented and deployed on engine. The UI prompts to create operator credentials on first use, with no setup code. Bind the shared inference and operator listener to loopback by default. Complete initial setup locally before making the UI reachable to others. Use password hashing and expiring operator sessions, and keep credentials and local runtime data out of the public repository.

- [x] **Add key management to the operator UI.** Implemented and deployed on engine. Manage and label client keys in **Configuration → Keys** and upstream credentials directly in **Configuration → Connections**. Support revoking Estuary client keys; upstream revocation stays with the provider. Support multiple active client keys with independent revocation. Require operator login before exposing key management.

- [ ] Use the console for real troubleshooting and configuration changes. Improve filters, rendering of large payloads, and form ergonomics where usage warrants it. Keep live routing separate from recorded decisions.

## P1 — Measure and bound local operation

- [ ] **Test payload size and concurrency together.** Measure event-loop delay, request latency, memory, and SQLite/WAL growth with concurrent requests and representative large logs. SQLite queries and JSON serialization currently run on the event loop; only move work off it if measurements justify the change.
- [ ] **Verify request-count eviction.** Configurable request-count retention is sufficient for now and does not guarantee a disk-size bound. Verify scoring and local quota history stop counting evicted attempts. Document cleanup and backup behavior.
- [ ] **Review the public API boundary before internet exposure.** Keep operator actions and payload logs local. Verify ingress upload limits and timeouts, credential handling, and behavior under many pending requests. Keep the deployment choice separate from this roadmap.

## Later, when there’s evidence

- [ ] Evaluate simple bandit exploration against retained attempt history if deterministic weighted routing leaves new or rarely used targets under-tested. Keep priority deterministic.
- [ ] **D5 — Provider quota sync (open, deferred).** Start when a configured upstream connection needs remote quota sync. Use the existing header or polling mechanism where it fits; add provider-specific handling only as needed. Verify scope, overlapping windows, resets, and concurrent-usage reconciliation against that connection, including whether polling double-counts charges already reflected in the provider snapshot. Local quota remains primary; remote data only caps it. See the [SAC audit](SAC-AUDIT.md#deviations-and-incomplete-requirements).
- [ ] Add upstream transport/OAuth integrations when needed, using the existing adapter boundary rather than a general plugin framework. Gemini and Anthropic Messages remain deferred.
- [ ] Revisit unresolved policy only when needed: provider caps without known resets, exact accounting of failed attempts and retry throttling, and any compatibility exceptions based on observed requests.

Not planned for now: downstream Chat Completions, distributed gateway failover, spend reporting, request replay, scheduled model tests, token quota enforcement, or a dedicated health endpoint.
