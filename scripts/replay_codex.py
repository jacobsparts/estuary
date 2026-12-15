"""Replay one saved Codex attempt without gateway routing. Dry run unless --live."""
import argparse
import asyncio
from collections import Counter
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import urllib.request

import httpx

URL = "https://chatgpt.com/backend-api/codex/responses"
DB = Path(__file__).resolve().parents[1] / ".state/gateway.sqlite"

def prepare(attempt, variant):
    with closing(sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("""
            SELECT a.sent,c.access_token,c.provider_account_id,v.version
            FROM attempts a JOIN managed_accounts m ON a.credential_id=m.id
            JOIN codex_private_accounts c ON c.account_id=m.id
            CROSS JOIN codex_private_client_version v
            WHERE a.id=? AND a.connection='codex' AND m.enabled AND m.proxy IS NULL
            AND NOT c.invalid AND c.expires_at > unixepoch()+120
        """, (attempt,)).fetchone()
    if not row:
        raise SystemExit("Need a retained direct attempt with a valid enabled account")
    sent, token, account, version = row
    body = json.loads(sent)
    items = body["input"]
    if (body.get("tools") or body.get("store") is not False or not body["stream"]
            or body.get("instructions") or items[0]["role"] != "developer"
            or any(i.get("role") not in ("user", "assistant") and i.get("type") != "reasoning"
                   for i in items[1:])):
        raise SystemExit("Expected a tool-free conversation with one leading developer message")
    if variant in ("drop-reasoning", "omni"):
        items[:] = [i for i in items if i.get("type") != "reasoning"]
    if variant in ("instructions", "omni", "joined", "top-flat", "flat"):
        blocks = items[0]["content"]
        separator = "" if variant in ("top-flat", "flat") else "\n\n"
        text = separator.join(b["text"] for b in blocks)
        if variant in ("joined", "flat"):
            items[0]["content"] = [{"type": "input_text", "text": text}]
        else:
            items.pop(0)
            body["instructions"] = text
    if variant in ("effort", "omni"):
        body.pop("reasoning", None)
    if variant in ("history", "omni"):
        for item in items:
            if item.get("role") in ("user", "assistant"):
                item.update(type="message", status="completed")
    headers = {"authorization": "Bearer " + token, "chatgpt-account-id": account,
               "content-type": "application/json", "accept": "text/event-stream",
               "originator": "codex_cli_rs", "user-agent": "codex_cli_rs/" + version,
               "version": version, "session_id": body["prompt_cache_key"],
               "openai-beta": "responses=experimental"}
    return json.dumps(body, separators=(",", ":")).encode(), headers

class Reader:
    def __init__(self):
        self.lines = Counter()
        self.tail = []
        self.previous = None
        self.streak = 0
        self.text = ""
        self.data = []
        self.stats = {"deltas": 0, "max_repeat": 0, "end": "eof"}

    def feed(self, line):
        if line.startswith("data:"):
            self.data.append(line[5:].lstrip())
        if line or not self.data:
            return False
        raw = "\n".join(self.data)
        self.data.clear()
        if raw == "[DONE]":
            self.stats["end"] = "done_marker"
            return True
        event = json.loads(raw)
        kind = event.get("type")
        if kind == "response.output_text.delta":
            self.stats["deltas"] += 1
            self.text += event["delta"]
            while "\n" in self.text:
                value, self.text = self.text.split("\n", 1)
                if value.strip():
                    self.streak = self.streak + 1 if self.previous == value else 1
                    self.previous = value
                    self.stats["streak"] = max(self.streak, self.stats.get("streak", 0))
                    self.lines[value] += 1
                    self.stats["max_repeat"] = max(self.stats["max_repeat"], self.lines[value])
                    self.tail.append(value)
                    self.tail = self.tail[-120:]
                    for period in range(1, 13):
                        repeats = max(6, (20 + period - 1) // period)
                        if self.tail[-period * repeats:] == self.tail[-period:] * repeats and len(self.tail) >= period * repeats:
                            self.stats.update(period=period, cycles=repeats, end="repeat_limit",
                                              noop=any("".join(s.split()) in ("forxin[]:pass", "for_in[]:pass", "forxin():pass", "for_in():pass") for s in self.tail[-period:]))
                            return True
            if self.stats["deltas"] >= 2000:
                self.stats["end"] = "delta_limit"
                return True
        if kind in ("response.completed", "response.incomplete", "response.failed", "error"):
            self.stats["end"] = kind
            usage = (event.get("response") or {}).get("usage") or {}
            self.stats["output_tokens"] = usage.get("output_tokens")
            self.stats["cached"] = (usage.get("input_tokens_details") or {}).get("cached_tokens")
            return True
        return False

async def httpx_run(data, headers, reader):
    async with httpx.AsyncClient(trust_env=False, timeout=30) as client:
        request = httpx.Request("POST", URL, headers=headers, content=data)
        response = await client.send(request, stream=True)
        try:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if reader.feed(line):
                    break
        finally:
            await response.aclose()

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None

def urllib_run(data, headers, reader):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    with opener.open(urllib.request.Request(URL, data, headers), timeout=30) as response:
        for line in response:
            if reader.feed(line.decode().rstrip("\r\n")):
                break

if __name__ == "__main__":
    import time
    import signal
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("attempt", type=int)
    parser.add_argument("variant", choices=["original", "omni", "instructions", "history", "effort", "drop-reasoning", "joined", "top-flat", "flat"])
    parser.add_argument("client", choices=["httpx", "urllib"])
    parser.add_argument("--live", action="store_true", help="Send one billable request directly to Codex")
    args = parser.parse_args()
    data, headers = prepare(args.attempt, args.variant)
    reader = Reader()
    result = dict(attempt=args.attempt, variant=args.variant, client=args.client,
                  body_hash=hashlib.sha256(data).hexdigest()[:12])
    if args.live:
        def deadline(*_):
            raise TimeoutError()
        signal.signal(signal.SIGALRM, deadline)
        signal.alarm(60)
        start = time.monotonic()
        try:
            if args.client == "httpx":
                asyncio.run(httpx_run(data, headers, reader))
            else:
                urllib_run(data, headers, reader)
        except Exception as exc:
            reader.stats["end"] = type(exc).__name__
            result["status"] = getattr(exc, "code", getattr(getattr(exc, "response", None), "status_code", None))
        finally:
            signal.alarm(0)
        result.update(reader.stats, seconds=round(time.monotonic()-start, 2))
    print(json.dumps(result))
