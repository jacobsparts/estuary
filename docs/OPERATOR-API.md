# Operator credential API

For the browser workflow, see [Usage](USAGE.md). These endpoints are for administration, not client inference.

`GET /api/config` returns `upstream` keyed by connection. Each value is an
ordered array of `{id, label, proxy, quota, model_quotas, rolling_limits, model_rolling_limits}` objects, with no `key`
or `secret`. For example:

```json
{
  "upstream": {
    "native": [
      {"id": "cred-primary", "label": "Primary", "proxy": null,
       "quota": {"requests": 100, "window_s": 3600}, "model_quotas": {},
       "rolling_limits": [{"requests": 10, "window_s": 60}, {"requests": 500, "window_s": 86400}],
       "model_rolling_limits": {}}
    ]
  }
}
```

In a `POST /api/config` Connections section save (`"section": "connections"`,
with connection settings in `values`), send the full ordered credential array
for each connection in `upstream`. Include the `id` for an existing row and omit
`key` to keep its secret, or supply `key` to replace it. Omit `id` and supply
`key` for a new row. The array order determines position. Leave a row out to
remove it, or send `[]` to clear that connection’s pool. `proxy: null` means
Direct, `quota: null` means no credential-wide fixed quota, and empty
`rolling_limits`, `model_quotas`, and `model_rolling_limits` mean no corresponding
rules. Each rolling rule uses `{ "requests": N, "window_s": S }`; both values must
be positive integers. Model names must be configured on the connection.
