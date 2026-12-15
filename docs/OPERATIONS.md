# Day-to-day operations

Use the operator console to see what Estuary is doing, publish changes and keep
your credentials and state in good order.

## Inspect requests

Start in **Requests**. Open a request and compare its final result with each
upstream attempt: a successful client response can hide a failed first target.
The `X-Request-ID` response header identifies the corresponding log entry.
Check **Routing** for target order and **Quota** for credential limits and
provider windows.

Logs can contain prompts, outputs and provider payloads. Treat request exports
and screenshots as sensitive. Set `retain_requests` to bound the number of
retained requests (default 1,000); a request count is not a disk-space limit.

## Publish configuration changes

Valid edits to a configuration section in the UI are saved automatically. For
text and number fields, press Enter or leave the field to commit the edit. Avoid
editing the same configuration through the UI and a text editor at once.

After editing the JSON file directly, send `SIGHUP` to the gateway process.
With the supplied service unit:

```sh
sudo systemctl reload estuary-gateway
journalctl -u estuary-gateway -n 50
```

Check the log and refresh the browser to confirm the new settings. If
validation fails, the running service keeps its previous settings; correct the
file before restarting. Changes to installed packages, including
[transport plugins](TRANSPORTS.md#external-packages), require a restart rather
than a reload.

## Rotate credentials

- **Client key:** create a replacement under **Configuration → Keys**, update
  the application, verify `/v1/models` with the new key and revoke the old key.
  A lost key cannot be displayed again.
- **Upstream key:** add a replacement under **Configuration → Connections**.
  Check its proxy and quota settings and verify that a request used it before
  removing the old credential. Revoke the old key at the provider as well.
- **Operator login:** sign out on shared devices. Sessions last eight hours and
  survive service restarts; restarting is not a way to sign out.

## Back up and restore

For a consistent offline backup, stop the service, copy the configuration and
SQLite state together, then start the service. For the
[installation guide](INSTALL.md) paths, run as the service account with
permission to manage the unit:

```sh
state="$HOME/.local/state/estuary"
umask 077
backup=$(mktemp -d "$HOME/estuary-backup.XXXXXXXX")
sudo systemctl stop estuary-gateway && cp -a "$state" "$backup/state"
sudo systemctl start estuary-gateway
```

Check that the copy succeeded, and preserve any SQLite sidecar files with the
database. Protect backups like credentials: they include recoverable upstream
secrets, sessions and request history. Keep an encrypted copy off the host.

To restore, stop the service, move the current state directory aside and copy
the backed-up directory into its place. Do not mix database files from
different snapshots. Check ownership, permissions, paths and installed plugins
before starting. Verify login, routes and a client request. Restoring old state
can bring back revoked client keys or sessions; review them immediately.

## Common problems

| Symptom | What to check |
| --- | --- |
| UI shows initial setup again | Stop and check `--database`, working directory and service user. A different path can open a new database. |
| Client receives 401 | Send an active Estuary key as `Authorization: Bearer …`, not a provider token or operator cookie. |
| Model absent from `/v1/models` | Check for a saved route. A model on a connection is not itself a published route. |
| No eligible target | Check connection and model concurrency, credential availability, cooldowns and quotas. Inspect each target, not just the first. |
| Provider rejected the request | Compare the submitted model and options with the provider's capabilities. Try a plain text request first. |
| Timeout or interrupted stream | Check target and route deadlines, upstream latency and proxy buffering. Once output reaches the client, Estuary cannot switch providers midstream. |
| Startup fails after plugin installation | Read the service log for duplicate names, missing dependencies or an API version mismatch. Restore the working package set before restarting. |

A disconnected client does not guarantee that upstream work or billing
stopped. Check the attempt history before retrying.
