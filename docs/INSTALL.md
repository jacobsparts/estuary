# Install Estuary

Estuary is one asynchronous Python process. It serves the Responses API and a
browser-based operator console on the same listener. The browser assets are
bundled: no Node, build step or separate web server is required.

Requirements: a POSIX host, Python 3.11 or newer, and an unprivileged account.

## First start

Get the source and create a virtual environment:

```sh
git clone https://github.com/jacobsparts/estuary.git
cd estuary
python3 -m venv .venv
.venv/bin/python -m pip install -e .
```

Choose a private directory for configuration and credentials. This example
places it outside the checkout and refuses to overwrite an existing directory:

```sh
state="$HOME/.local/state/estuary"
umask 077
mkdir -p "$HOME/.local/state"
mkdir "$state" && printf '%s\n' '{"connections":{},"routes":{}}' > "$state/config.json"
```

If the directory already exists, inspect it before continuing. Start Estuary
with the same paths on every subsequent run:

```sh
state="$HOME/.local/state/estuary"
.venv/bin/python -m estuary_gateway --config "$state/config.json" \
  --database "$state/gateway.sqlite" --host 127.0.0.1 --port 8781
```

Open <http://127.0.0.1:8781/> and create the operator account with a password
of at least 12 characters. **There is no setup code.** Keep the listener
private until you have claimed that account.

From a workstation, reach a remote loopback-only instance with an SSH tunnel:

```sh
ssh -N -L 8781:127.0.0.1:8781 user@host
```

An empty routing list is normal. Continue with
[Connect a provider and make your first request](USAGE.md). The bundled
[example configuration](../example.json) shows a two-target route, but its
local upstream servers are not included.

## Run as a service

Stop the foreground process with Ctrl+C first. Adapt the
[systemd unit](../deploy/estuary-gateway.service) before installing it. The
template uses an `estuary` service account, a checkout at `/opt/estuary` and
state at `/var/lib/estuary`. Create the account or name an existing
unprivileged account, then set `User`, `WorkingDirectory`, the interpreter and
both state paths to match your installation. Use absolute paths, not `$HOME`.

The template binds to loopback. Changing the bind address exposes both the
operator console and inference API there. Install your edited copy as
`/etc/systemd/system/estuary-gateway.service`, then run:

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now estuary-gateway
systemctl status estuary-gateway
journalctl -u estuary-gateway -n 50
```

The service account needs write access to the state directory, not just the
database file. Keep `UMask=0077`. Run only one process per database.

For network access, provide TLS and restrict access to operator pages and
endpoints. If only API clients need access, proxy just `/v1/models` and
`/v1/responses`, and disable response buffering for streaming. See
[Day-to-day operations](OPERATIONS.md) for reloads, backups and recovery.
