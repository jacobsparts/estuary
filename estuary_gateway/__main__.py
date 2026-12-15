import argparse
import asyncio
import contextlib
import logging
import signal
import socket
from pathlib import Path

import uvicorn

from .gateway import Gateway
from .ui import operator_app


class Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self):
        yield  # Signal handling is installed by run().


def bind(host, port):
    family, kind, proto, _, address = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)[0]
    sock = socket.socket(family, kind, proto)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(address)
        sock.setblocking(False)
        return sock
    except BaseException:
        sock.close()
        raise


async def run(args):
    loop = asyncio.get_running_loop()
    with contextlib.ExitStack() as stack:
        listener = stack.enter_context(bind(args.host, args.port))
        gateway = Gateway(args.config, args.database)
        operator = operator_app(gateway)

        async def app(scope, receive, send):
            path = scope.get("path", "")
            handler = gateway.app if path == "/v1" or path.startswith("/v1/") else operator
            await handler(scope, receive, send)

        server = Server(uvicorn.Config(app, proxy_headers=False, lifespan="off", ws="none",
                                       timeout_graceful_shutdown=5))

        def stop():
            server.should_exit = True

        def reload_config():
            try:
                gateway.apply()
                logging.getLogger(__name__).info("Configuration reloaded")
            except (ValueError, OSError) as exc:
                logging.getLogger(__name__).error("Reload rejected: %s", exc)

        for sig, handler in [(signal.SIGINT, stop), (signal.SIGTERM, stop), (signal.SIGHUP, reload_config)]:
            loop.add_signal_handler(sig, handler)
            stack.callback(loop.remove_signal_handler, sig)

        async with gateway.lifespan(gateway.app):
            try:
                await server.serve(sockets=[listener])
            finally:
                # Uvicorn cancels outstanding ASGI tasks on grace timeout but doesn't join them.
                await asyncio.gather(*server.server_state.tasks, return_exceptions=True)


def main():
    parser = argparse.ArgumentParser(description="Single-process Estuary Responses gateway (POSIX)")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--database", type=Path, default=Path("gateway.sqlite"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8781)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(run(args))
    except (OSError, ValueError) as exc:
        parser.exit(1, f"gateway: {exc}\n")


if __name__ == "__main__":
    main()
