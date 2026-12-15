# Connect a provider and make your first request

This walkthrough assumes a running [installation](INSTALL.md) and an operator
login. You will need access to an upstream model; Estuary does not host models.

Two kinds of credentials are involved: **your application sends an Estuary
client key to Estuary; Estuary sends an upstream credential to the provider.**
Do not substitute one for the other.

## 1. Add a connection

In **Configuration → Connections**, add a connection named `primary`. Choose a
transport that matches the provider's API, not your application's client:

| Provider accepts | Transport | Connection settings |
| --- | --- | --- |
| Responses | `responses` | Provider API base URL, including any version prefix |
| Chat Completions | `chat` | Same URL convention; Estuary translates supported requests |
| Plugin-specific protocol | Plugin name | Follow the plugin’s authentication and endpoint instructions |

If the provider endpoint is `https://provider.example/v1/responses`, enter
`https://provider.example/v1`, **not** the full endpoint. Replace the example
host with your provider's host.

For a provider key, select `api_key` and choose **Add credential**. Give it a
recognizable label. Choose `none` only if the upstream accepts unauthenticated
requests. Add a model using the exact ID the provider expects. Press Enter or
leave the field to commit each edit; check for validation errors before
continuing.

## 2. Give the model a public name

In **Configuration → Routes**, add a route named `demo`. Add `primary` and the
model you just configured as its first target. Use `priority` to try targets in
order. Wait for the configuration to save, then check **Routing** to see where
the name points.

Your clients request `demo`. You can add another provider as a second target
later without changing any client settings.

To expose the upstream model ID unchanged, use **Create route** next to the
saved model instead. With on-demand routes enabled, requesting a configured
model ID can also create a persistent route. See
[publishing models](CONFIGURATION.md#publishing-models) for name resolution and
direct requests.

## 3. Create a client key

In **Configuration → Keys**, create a key and copy it while it is visible. Use
a separate key per application so you can revoke one without interrupting the
others.

In Bash, read the key without putting it in shell history:

```bash
read -rsp 'Estuary client key: ' CLIENT_KEY; echo
API=http://127.0.0.1:8781/v1
curl -sS -H "Authorization: Bearer $CLIENT_KEY" "$API/models"
```

Look for `demo` in the response. Listing models checks authentication and route
publication, not whether the provider works.

## 4. Send a request

This makes a real upstream call and may incur charges. Replace `demo` if you
chose another route name.

```bash
curl -sS "$API/responses" \
  -H "Authorization: Bearer $CLIENT_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"model":"demo","input":"Say hello in one sentence.","stream":false}'
```

For server-sent events (SSE), enable streaming and disable curl's output
buffer:

```bash
curl -sS -N "$API/responses" \
  -H "Authorization: Bearer $CLIENT_KEY" \
  -H 'Content-Type: application/json' \
  --data '{"model":"demo","input":"Count to three.","stream":true}'
unset CLIENT_KEY
```

A successful stream ends with `response.completed`. Open **Requests** and select
the request to see the actual provider attempts. If it failed, see
[Common problems](OPERATIONS.md#common-problems).

## Configure an application

Use a client that supports the Responses API. Set its base URL to
`http://127.0.0.1:8781/v1`, its API key to the Estuary client key and its model
to `demo`. Choose Responses even when the selected upstream uses `chat`.
Estuary does not provide a client-facing `/v1/chat/completions` endpoint.

### Compatibility limits

- Native Responses passes options through, with route model/stream selection
  and stateless foreground inference only. Chat projection is deliberately
  narrower: text, image URLs, inline WAV/MP3, function tools and string tool
  results, selected request options, and text/refusal/audio output. Audio
  output uses a gateway extension (`output_audio` with nested `audio`), not a
  promise of official Responses SDK support. Chat cannot reconstruct a turn
  from a provider audio ID. Unsupported or lossy Chat input (for example,
  hosted tools, file references or reasoning summaries) fails before the
  selected upstream is called and does not fall back. Chat SSE expects a single
  choice, tool ID/name on the first tool delta, and `[DONE]`; it requests
  usage with `stream_options.include_usage`.
- Upstream invalid-request failures are terminal; transport errors, timeouts,
  throttling and most other upstream errors permit fallback only before client
  output. Cancellation closes the upstream transport; it does not guarantee
  that the provider stopped processing or billing. An admitted attempt's
  timeout includes reading and forwarding its stream. If a timeout is the
  failure returned before client output, the gateway returns HTTP 504, even if
  upstream error headers arrived before the body stalled. After streaming
  starts, the gateway sends an SSE error instead of changing the HTTP status.
  There is no heartbeat or ingress upload deadline; set ingress limits
  appropriately. Defaults cap request/decoded upstream bytes at 16/32 MiB.
