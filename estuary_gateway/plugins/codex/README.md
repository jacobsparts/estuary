# Codex accounts

This plugin ships with Estuary. Its only credential selection strategy is
`reset-aware`. To remove it, first remove the managed accounts and their
connections in the console, then delete `estuary_gateway/plugins/codex/`
and restart from source or rebuild and reinstall Estuary.

Create a connection with `"transport": "codex"` and `"auth": "managed"`. Codex endpoints are fixed trusted provider URLs, so `base_url` is optional and unused. Each managed account may use Direct or a saved proxy; every enrollment, refresh, inference, catalog, inspection, and removal call uses the shared HTTP client selected for that account.

```json
{
  "proxies": {"codex": "http://proxy.example:8080"},
  "connections": {
    "codex": {
      "transport": "codex",
      "auth": "managed",
      "models": {"gpt-codex": {}}
    }
  },
  "routes": {
    "codex": {"targets": [{"connection": "codex", "model": "gpt-codex"}]}
  }
}
```

For a managed setup: create the operator login, add a Codex connection with
`"auth": "managed"`, and define its models and route as shown above.
Open the operator console, choose the connection, and use **Enroll managed account**. Switching a connection to Codex automatically selects managed authentication and hides irrelevant HTTP base URL and quota controls. Open the displayed provider link, enter its one-time code, then continue enrollment until the account becomes enabled. **Reconnect** preserves the Estuary account ID but rejects a different provider identity. Account credentials and transient enrollment state are stored only in `codex_private_*` SQLite tables; inspection and logs never expose tokens.

Codex starts with the bundled stable client version or the higher version cached in SQLite. It checks the public npm release metadata at startup and daily, sending no account credentials; failed checks and older releases never lower the version. The same version is used for the catalog query and provider request headers.

The Codex transport moves a leading text-only `system` message into empty or absent
`instructions` when another input item follows, joining text blocks with a blank line.
Other system messages retain the `developer` fallback. The transport checks output
text deltas for exact, nonblank multiline cycles of at most 1,024 characters across
8,192 consecutive characters in one part. Detection fails the attempt as retryable;
fallback is possible only before client output starts. Intentionally repeated text
can also meet this threshold.

Codex always requests upstream SSE, reconstructs missing terminal text and function calls from events, and applies 60-second first-event and 30-second thinking/answering inactivity limits within the route deadlines. Reset-aware selection refreshes stale usage for eligible accounts, prefers the earliest effective quota reset or credit expiry, and holds the last 5% in reserve until no account above 5% is available. Selection does not spend credits. Token refresh is serialized per account, rotates refresh tokens, and replays an authentication failure at most once. `catalog_polling` may enable authoritative catalog polling. Generic quota polling is not provided by this transport.

Codex checks account caches at startup and roughly once a minute thereafter. It fetches usage only when the snapshot is missing or at least an hour old, and reset-credit inventory only when missing or at least 12 hours old. Headers and stream events update cached usage. Like standalone `codex-gateway`, Estuary sends a real, staggered `gpt-5.6-luna` inference ping to each usable account about every five hours, even while idle. These pings can consume upstream quota and are not client requests.

**Quota** shows cached provider data inline for each credential. The **↻** button fetches current usage and credits without spending anything. **Apply reset credit** is separately confirmed. Automatic resets require per-account opt-in via **Configuration → Connections → Connection settings → Managed accounts**; they can recheck the provider and spend credits nearing expiry or when a connection’s valid account pool is depleted. The plugin records an idempotency marker before submission and does not automatically retry an uncertain spend.
