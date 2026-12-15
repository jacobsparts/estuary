"""Native upstream Responses transport."""
from contextlib import aclosing

from .contract import Capabilities, ProtocolError, StreamFailure, priority, round_robin
from .http import execute, get_json, parse_catalog, parse_quota, parse_response_quota
from .wire import frames, object_json


def response_object(body):
    if isinstance(body, dict) and "error" in body and body["error"] is not None:
        raise StreamFailure({"error": body["error"]})
    if not isinstance(body, dict) or not isinstance(body.get("id"), str) or not isinstance(body.get("output"), list):
        raise ProtocolError("invalid Responses result")
    if body.get("status") in ("failed", "cancelled"):
        raise StreamFailure({"error": body.get("error") or {"message": "upstream response failed"}})
    return body


class Responses:
    selection_strategies = {"priority": priority, "round-robin": round_robin}
    capabilities = Capabilities(base_url=True, http=True, catalog=True, quota=True)

    @staticmethod
    def _headers(account, stream):
        headers = {"accept": "text/event-stream" if stream else "application/json",
                   "content-type": "application/json"}
        if account is not None:
            headers["authorization"] = "Bearer " + account.secret
        return headers

    @staticmethod
    def _get(upstream, account, services, path):
        headers = {"accept": "application/json"}
        if account is not None:
            headers["authorization"] = "Bearer " + account.secret
        return get_json(upstream, path, headers=headers, services=services)

    async def catalog(self, upstream, account, services):
        return parse_catalog(await self._get(upstream, account, services, "/models"))

    def response_quota(self, headers, model, observed):
        return parse_response_quota(headers, model, observed)

    async def quota(self, upstream, account, services, path):
        return parse_quota(await self._get(upstream, account, services, path))

    @staticmethod
    def _payload(body, model, stream):
        return {**body, "model": model, "stream": stream}

    @staticmethod
    async def _stream(response, limit, publish, on_event=None, *, read_frame=None, finish=None):
        source = frames(response, limit)
        async with aclosing(source):
            return await Responses._read_stream(source, publish, on_event, read_frame, finish)

    @staticmethod
    async def _read_stream(source, publish, on_event, read_frame, finish):
        held = []
        started = False
        while True:
            try:
                name, text = await (anext(source) if read_frame is None else read_frame(source))
            except StopAsyncIteration:
                break
            if text == "[DONE]":
                break
            event = object_json(text)
            kind = event.get("type", name)
            if not isinstance(kind, str) or not kind or "\r" in kind or "\n" in kind or name not in (None, kind):
                raise ProtocolError("invalid Responses event type")
            if kind in ("error", "response.failed", "response.cancelled"):
                raise StreamFailure({"error": event.get("error") or (event.get("response") or {}).get("error") or event})
            if on_event is not None:
                on_event(event)
            final = None
            if kind in ("response.completed", "response.incomplete"):
                raw = event.get("response")
                final = response_object(raw if finish is None else finish(event))
                if finish is not None:
                    event = {**event, "response": final}
            if publish is not None and kind != "codex.rate_limits":
                if not started and kind in ("response.created", "response.in_progress", "response.queued"):
                    if len(held) >= 32:
                        raise ProtocolError("too many upstream lifecycle events")
                    held.append((kind, event))
                else:
                    for k, e in held:
                        await publish(k, e)
                    held.clear()
                    await publish(kind, event)
                    started = True
            if final is not None:
                return raw, final
        raise ProtocolError("Responses stream ended without a terminal response")

    @staticmethod
    async def _complete(raw):
        return response_object(raw)

    async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
        payload = self._payload(body, model, stream)
        if stream:
            return await execute(upstream, "/responses", payload, headers=self._headers(account, True), account=account, stream=True,
                                 services=services, consume=lambda response: self._stream(
                                     response, upstream.max_bytes, publish))
        return await execute(upstream, "/responses", payload, headers=self._headers(account, False), account=account, stream=False,
                             services=services, consume=self._complete)
