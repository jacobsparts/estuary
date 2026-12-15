"""Shared JSON and bounded upstream body readers."""
import json

from .contract import ProtocolError


def loads(data):
    def invalid(_):
        raise ValueError("non-finite JSON number")

    def finite(raw):
        v = float(raw)
        if v in (float('inf'), -float('inf')):
            return invalid(raw)
        return v

    return json.loads(data, parse_constant=invalid, parse_float=finite)


def dump(value):
    return json.dumps(value, ensure_ascii=True, separators=(",", ":"), allow_nan=False)


async def frames(response, limit):
    """Parse SSE without depending on HTTP chunk boundaries; cap decoded bytes."""
    total = 0
    partial = bytearray()
    event, data = None, []
    after_cr = False
    async for chunk in response.aiter_bytes():
        total += len(chunk)
        if total > limit:
            raise ProtocolError("upstream body exceeded configured limit")
        if after_cr and chunk.startswith(b"\n"):
            chunk = chunk[1:]
        after_cr = chunk.endswith(b"\r") if chunk else False
        chunk = chunk.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
        lines = chunk.split(b"\n")
        for line in lines[:-1]:
            partial.extend(line)
            text = partial.decode("utf-8")
            partial.clear()
            if not text:
                if data:
                    yield event, "\n".join(data)
                event, data = None, []
            elif text.startswith("event:"):
                event = text[6:].removeprefix(" ")
            elif text.startswith("data:"):
                data.append(text[5:].removeprefix(" "))
        partial.extend(lines[-1])


async def read_body(response, limit):
    data = bytearray()
    async for chunk in response.aiter_bytes():
        data.extend(chunk)
        if len(data) > limit:
            raise ProtocolError("upstream body exceeded configured limit")
    return bytes(data)


def object_json(data):
    result = loads(data)
    if not isinstance(result, dict):
        raise ProtocolError("upstream returned a non-object JSON body")
    return result
