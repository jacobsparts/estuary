# Install Estuary

Start from the project directory on a POSIX host with Python 3.11 or newer, `venv` and pip. Run as an unprivileged account. The browser UI is included; you don't need Node or a separate web server.

## First start

Use a new state directory. This example keeps configuration and credentials outside the checkout and refuses to overwrite an existing directory.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -e .
state="$HOME/.local/state/estuary"
umask 077
mkdir -p "$HOME/.local/state"
mkdir "$state" && printf '%s\n' '{"connections":{},"routes":{}}' > "$state/config.json"
```

If the directory already exists, check its contents before proceeding. Use the same paths on subsequent starts, without repeating setup:

```sh
state="$HOME/.local/state/estuary"
.venv/bin/python -m estuary_gateway --config "$state/config.json" \
  --database "$state/gateway.sqlite" --host 127.0.0.1 --port 8781
```

Open <http://127.0.0.1:8781/> and create the operator account. **There is no setup code.** Keep the listener private until you have claimed the account. For a remote host, keep Estuary on loopback and run `ssh -N -L 8781:127.0.0.1:8781 user@host` on your workstation.

An empty routing list is expected. Continue with [Connect a provider and send a request](USAGE.md). The bundled [example configuration](../example.json) shows a two-target route, but its local upstream servers are not included.

## Run as a service

Stop the foreground process with Ctrl+C first. Adapt the [systemd unit](../deploy/estuary-gateway.service) before installing it. The template uses an `estuary` service account, a checkout at `/opt/estuary` and state at `/var/lib/estuary`. Create the account or specify an existing unprivileged account, and set `User`, `WorkingDirectory`, the interpreter and both state paths to match your installation. Use absolute paths, not `$HOME`. The template binds to loopback; changing the bind address exposes both the operator UI and inference API on that address.

The service account needs write access to the state directory, not just the database file. Keep `UMask=0077`. Save your edited copy as `/etc/systemd/system/estuary-gateway.service`, then run:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now estuary-gateway
systemctl status estuary-gateway
journalctl -u estuary-gateway -n 50
```

Run only one process per database. For network access, provide TLS and restrict access to operator pages and endpoints. If only API clients need access, proxy only `/v1/models` and `/v1/responses`. Disable response buffering for streaming. See [operations](OPERATIONS.md) for backups and reloads.
