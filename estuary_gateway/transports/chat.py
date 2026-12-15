"""Upstream Chat Completions transport and Responses projection."""
import time
import uuid

from .contract import Capabilities, ProjectionError, ProtocolError, StreamFailure, priority, round_robin
from .http import execute, get_json, parse_catalog, parse_quota, parse_response_quota
from .wire import frames, object_json


def fields(obj, allowed, label):
    if not isinstance(obj, dict) or obj.keys() - set(allowed.split()):
        raise ProjectionError(f"unsupported or malformed Chat projection: {label}")


def string(obj, key):
    value = obj.get(key)
    if not isinstance(value, str):
        raise ProjectionError(f"{key} must be a string")
    return value


def parts(content, role):
    if isinstance(content, str):
        return content
    if not isinstance(content, list) or not content:
        raise ProjectionError("message content must be a string or nonempty array")
    result = []
    for p in content:
        kind = p.get("type") if isinstance(p, dict) else None
        if kind == ("output_text" if role == "assistant" else "input_text"):
            fields(p, "type text annotations logprobs" if role == "assistant" else "type text", "text part")
            if p.get("annotations", []) != []:
                raise ProjectionError("Chat cannot represent annotations")
            result.append({"type": "text", "text": string(p, "text")})
        elif role == "user" and kind == "input_image":
            fields(p, "type image_url detail", "image part")
            image = {"url": string(p, "image_url")}
            if "detail" in p:
                if p["detail"] not in ("auto", "low", "high"):
                    raise ProjectionError("unsupported image detail")
                image["detail"] = p["detail"]
            result.append({"type": "image_url", "image_url": image})
        elif role == "user" and kind == "input_audio":
            fields(p, "type input_audio", "audio part")
            audio = p.get("input_audio")
            fields(audio, "data format", "audio data")
            string(audio, "data")
            if string(audio, "format") not in ("wav", "mp3"):
                raise ProjectionError("unsupported input audio format")
            result.append(p)
        elif role == "assistant" and kind == "refusal":
            fields(p, "type refusal", "refusal part")
            result.append({"type": "refusal", "refusal": string(p, "refusal")})
        else:
            raise ProjectionError("Chat cannot represent this message part")
    return result


def messages(body):
    result = []
    if "instructions" in body:
        result.append({"role": "developer", "content": string(body, "instructions")})
    items = body.get("input")
    if isinstance(items, str):
        return result + [{"role": "user", "content": items}]
    if not isinstance(items, list) or not items:
        raise ProjectionError("input must be a string or nonempty array for Chat")
    pending = set()
    previous_call = False
    reasoning = []
    for item in items:
        kind = item.get("type", "message") if isinstance(item, dict) else None
        if kind == "reasoning":
            fields(item, "type id status content summary encrypted_content", "reasoning item")
            if pending:
                raise ProjectionError("missing tool results")
            content = item.get("content")
            if content is None:
                content = []
            if not isinstance(content, list):
                raise ProjectionError("reasoning content must be an array")
            for part in content:
                fields(part, "type text", "reasoning part")
                if part.get("type") != "reasoning_text":
                    raise ProjectionError("unsupported reasoning content part")
                text = string(part, "text")
                if text:
                    reasoning.append(text)
        elif kind == "message":
            fields(item, "type role content id status", "message")
            role = item.get("role")
            if role not in ("user", "assistant", "system", "developer") or pending:
                raise ProjectionError("invalid role or missing tool results")
            if reasoning and role != "assistant":
                result.append({"role": "assistant", "reasoning_content": "".join(reasoning)})
                reasoning.clear()
            result.append({"role": role, "content": parts(item.get("content"), role)})
            if reasoning:
                result[-1]["reasoning_content"] = "".join(reasoning)
                reasoning.clear()
        elif kind == "function_call":
            fields(item, "type call_id name arguments id status", "function call")
            cid = string(item, "call_id")
            if not previous_call:
                if pending:
                    raise ProjectionError("missing tool results")
                if reasoning or not result or result[-1]["role"] != "assistant":
                    result.append({"role": "assistant"})
                if reasoning:
                    result[-1]["reasoning_content"] = "".join(reasoning)
                    reasoning.clear()
                result[-1]["tool_calls"] = []
            if not cid or cid in pending:
                raise ProjectionError("empty or duplicate call_id")
            pending.add(cid)
            result[-1]["tool_calls"].append({"id": cid, "type": "function", "function": {
                "name": string(item, "name"), "arguments": string(item, "arguments")}})
        elif kind == "function_call_output":
            fields(item, "type call_id output id status", "tool output")
            cid = string(item, "call_id")
            if cid not in pending:
                raise ProjectionError("tool result has no matching call")
            pending.remove(cid)
            result.append({"role": "tool", "tool_call_id": cid, "content": string(item, "output")})
        else:
            raise ProjectionError("Chat cannot represent this input item")
        if "status" in item and item["status"] != "completed":
            raise ProjectionError("Chat cannot represent a non-completed input item")
        if "id" in item:
            string(item, "id")  # Local item identity, not part of the model input.
        previous_call = kind == "function_call"
    if pending:
        raise ProjectionError("missing tool results")
    if reasoning:
        result.append({"role": "assistant", "reasoning_content": "".join(reasoning)})
    return result


def is_number(value):
    return type(value) in (int, float)


def chat_body(body):
    fields(body, "model input instructions stream max_output_tokens reasoning tools tool_choice "
           "parallel_tool_calls temperature top_p prompt_cache_key prompt_cache_retention prompt_cache_options "
           "store metadata service_tier safety_identifier text top_logprobs modalities audio", "request options")
    result = {"messages": messages(body)}
    for key, valid in {
        "temperature": lambda v: is_number(v) and 0 <= v <= 2,
        "top_p": lambda v: is_number(v) and 0 <= v <= 1,
        "max_output_tokens": lambda v: type(v) is int and v > 0,
        "parallel_tool_calls": lambda v: type(v) is bool, "store": lambda v: type(v) is bool,
        "prompt_cache_key": lambda v: isinstance(v, str),
        "prompt_cache_retention": lambda v: v in ("in-memory", "24h"),
        "prompt_cache_options": lambda v: isinstance(v, dict),
        "metadata": lambda v: isinstance(v, dict) and all(isinstance(x, str) for x in v.values()),
        "service_tier": lambda v: isinstance(v, str), "safety_identifier": lambda v: isinstance(v, str),
        "modalities": lambda v: isinstance(v, list) and bool(v) and all(x in ("text", "audio") for x in v),
    }.items():
        if key in body:
            if not valid(body[key]):
                raise ProjectionError(f"invalid {key}")
            result["max_completion_tokens" if key == "max_output_tokens" else key] = body[key]
    if "audio" in body:
        audio = body["audio"]
        fields(audio, "voice format", "audio options")
        string(audio, "voice")
        string(audio, "format")
        result["audio"] = audio
    if "reasoning" in body:
        r = body["reasoning"]
        fields(r, "effort", "reasoning")
        if "effort" in r:
            result["reasoning_effort"] = r["effort"]
    if "tools" in body:
        if not isinstance(body["tools"], list):
            raise ProjectionError("tools must be an array")
        result["tools"] = []
        for tool in body["tools"]:
            fields(tool, "type name description parameters strict", "function definition")
            if tool.get("type") != "function":
                raise ProjectionError("only function tools can be projected to Chat")
            string(tool, "name")
            for key, typ in (("description", str), ("parameters", dict), ("strict", bool)):
                if key in tool and tool[key] is not None and not isinstance(tool[key], typ):
                    raise ProjectionError(f"invalid tool {key}")
            result["tools"].append({"type": "function", "function": {k: v for k, v in tool.items() if k != "type"}})
    if "tool_choice" in body:
        choice = body["tool_choice"]
        if choice in ("auto", "none", "required"):
            result["tool_choice"] = choice
        else:
            fields(choice, "type name", "tool choice")
            if choice.get("type") != "function":
                raise ProjectionError("unsupported tool choice")
            result["tool_choice"] = {"type": "function", "function": {"name": string(choice, "name")}}
    if "text" in body:
        text = body["text"]
        fields(text, "format", "text options")
        fmt = text.get("format")
        fields(fmt, "type name schema strict description", "text format")
        kind = fmt.get("type")
        if kind in ("text", "json_object"):
            fields(fmt, "type", "text format")
            result["response_format"] = fmt
        elif kind == "json_schema" and isinstance(fmt.get("schema"), dict):
            string(fmt, "name")
            if ("strict" in fmt and type(fmt["strict"]) is not bool
                    or "description" in fmt and not isinstance(fmt["description"], str)):
                raise ProjectionError("invalid json_schema options")
            result["response_format"] = {"type": kind, "json_schema": {k: v for k, v in fmt.items() if k != "type"}}
        else:
            raise ProjectionError("unsupported text format")
    if "top_logprobs" in body:
        n = body["top_logprobs"]
        if type(n) is not int or not 0 <= n <= 20:
            raise ProjectionError("invalid top_logprobs")
        result.update(logprobs=n > 0, top_logprobs=n)
    return result


def new_id(prefix):
    return prefix + uuid.uuid4().hex


def usage_from_chat(u):
    if u is None:
        return None
    return {
        "input_tokens": u.get("prompt_tokens", 0),
        "output_tokens": u.get("completion_tokens", 0),
        "total_tokens": u.get("total_tokens", 0),
        "input_tokens_details": {"cached_tokens": (u.get("prompt_tokens_details") or {}).get("cached_tokens", 0)},
        "output_tokens_details": {"reasoning_tokens": (u.get("completion_tokens_details") or {}).get("reasoning_tokens", 0)},
    }


class ChatOutput:
    def __init__(self, raw, publish=None):
        self.publish = publish
        self.seq = 0
        self.output = []
        self.message_index = None
        self.reasoning_index = None
        self.tool_indexes = {}
        self.part_indexes = {}
        self.head = {"id": new_id("resp_"), "object": "response", "created_at": raw.get("created", int(time.time())),
                     "model": raw.get("model"), "error": None}

    def envelope(self, status, reason=None, usage=None):
        return {**self.head, "status": status, "output": self.output[:], "usage": usage_from_chat(usage),
                "incomplete_details": {"reason": reason} if reason else None}

    async def event(self, kind, **data):
        if self.publish:
            await self.publish(kind, {"type": kind, "sequence_number": self.seq, **data})
            self.seq += 1

    async def start(self):
        if self.seq == 0:
            await self.event("response.created", response=self.envelope("in_progress"))
            await self.event("response.in_progress", response=self.envelope("in_progress"))

    async def add(self, item):
        i = len(self.output)
        self.output.append(item)
        await self.event("response.output_item.added", output_index=i, item=item)
        return i

    async def content(self, kind, value, logprobs=None):
        if not isinstance(value, str):
            raise ProtocolError("invalid Chat content delta")
        await self.start()
        if self.message_index is None:
            self.message_index = await self.add({"type": "message", "id": new_id("msg_"), "role": "assistant",
                                                 "status": "in_progress", "content": []})
        i = self.message_index
        item = self.output[i]
        if kind not in self.part_indexes:
            self.part_indexes[kind] = len(item["content"])
            part = {"type": kind, kind.removeprefix("output_"): ""} if kind != "output_text" else {
                "type": kind, "text": "", "annotations": [], "logprobs": []}
            if kind == "output_audio":
                part = {"type": kind, "audio": {}}
            item["content"].append(part)
            await self.event("response.content_part.added", output_index=i, item_id=item["id"],
                             content_index=self.part_indexes[kind], part=part)
        j = self.part_indexes[kind]
        part = item["content"][j]
        if kind == "output_audio":
            field = logprobs
            part["audio"][field] = part["audio"].get(field, "") + value
            extra = {"field": field}
        else:
            field = "text" if kind == "output_text" else "refusal"
            part[field] += value
            extra = {"logprobs": logprobs or []} if kind == "output_text" else {}
            if kind == "output_text":
                part["logprobs"].extend(logprobs or [])
        await self.event(f"response.{kind}.delta", output_index=i, item_id=item["id"], content_index=j,
                         delta=value, **extra)

    async def tool(self, index, call):
        fn = call.get("function") or {}
        if call.get("type", "function") != "function" or not isinstance(fn, dict):
            raise ProtocolError("unsupported Chat tool output")
        call_id, name = call.get("id"), fn.get("name")
        if index not in self.tool_indexes:
            if not isinstance(call_id, str) or not call_id or not isinstance(name, str) or not name:
                raise ProtocolError("Chat tool stream must declare id and name on the first delta")
            await self.start()
            self.tool_indexes[index] = await self.add({"type": "function_call", "id": new_id("fc_"),
                "call_id": call_id, "name": name, "arguments": "", "status": "in_progress"})
        i = self.tool_indexes[index]
        item = self.output[i]
        if call_id not in (None, item["call_id"]) or name not in (None, "", item["name"]):
            raise ProtocolError("Chat tool id or name changed mid-stream")
        args = fn.get("arguments")
        if args is not None:
            if not isinstance(args, str):
                raise ProtocolError("invalid Chat tool arguments")
            item["arguments"] += args
            await self.event("response.function_call_arguments.delta", output_index=i, item_id=item["id"], delta=args)

    async def reasoning(self, text):
        if not isinstance(text, str):
            raise ProtocolError("invalid Chat reasoning delta")
        if not text:
            return
        await self.start()
        if self.reasoning_index is None:
            self.reasoning_index = await self.add({"type": "reasoning", "id": new_id("rs_"),
                "status": "in_progress", "summary": [], "content": [{"type": "reasoning_text", "text": ""}]})
        i = self.reasoning_index
        item = self.output[i]
        item["content"][0]["text"] += text
        await self.event("response.reasoning_text.delta", output_index=i, item_id=item["id"],
                         content_index=0, delta=text)

    async def apply(self, message, logprobs=None):
        if message.get("role") not in (None, "assistant") or message.get("function_call") is not None:
            raise ProtocolError("unsupported Chat message output")
        if message.get("reasoning_content") is not None:
            await self.reasoning(message["reasoning_content"])
        for kind, field in (("output_text", "content"), ("refusal", "refusal")):
            if message.get(field) is not None and (message[field] != "" or self.message_index is not None):
                await self.content(kind, message[field], (logprobs or {}).get("content") if field == "content" else None)
        audio = message.get("audio")
        if audio is not None:
            if not isinstance(audio, dict) or audio.keys() - {"id", "data", "transcript", "expires_at"}:
                raise ProtocolError("invalid Chat audio output")
            for k, v in audio.items():
                if v is None:
                    continue
                if k in ("id", "expires_at"):
                    if self.message_index is None or "output_audio" not in self.part_indexes:
                        await self.content("output_audio", "", "data")
                    part = self.output[self.message_index]["content"][self.part_indexes["output_audio"]]
                    part["audio"][k] = v
                else:
                    await self.content("output_audio", v, k)
        for i, call in enumerate(message.get("tool_calls") or []):
            index = call.get("index", i)
            if type(index) is not int or index < 0:
                raise ProtocolError("invalid Chat tool index")
            await self.tool(index, call)

    async def finish(self, finish, usage):
        reason = {"length": "max_output_tokens", "content_filter": "content_filter"}.get(finish)
        if not reason and finish not in ("stop", "tool_calls"):
            raise ProtocolError("unsupported or missing Chat finish reason")
        status = "incomplete" if reason else "completed"
        await self.start()
        for i, item in enumerate(self.output):
            item["status"] = status
            common = {"output_index": i, "item_id": item["id"]}
            if item["type"] == "function_call":
                await self.event("response.function_call_arguments.done", **common, arguments=item["arguments"], name=item["name"])
            for j, part in enumerate(item.get("content", [])):
                kind = part["type"]
                payload = {k: v for k, v in part.items() if k not in ("type", "annotations")}
                await self.event(f"response.{kind}.done", **common, content_index=j, **payload)
                if kind != "reasoning_text":
                    await self.event("response.content_part.done", **common, content_index=j, part=part)
            await self.event("response.output_item.done", output_index=i, item=item)
        result = self.envelope(status, reason, usage)
        await self.event(f"response.{status}", response=result)
        return result


def chat_choice(raw, allow_empty=False):
    if "error" in raw:
        raise StreamFailure(raw)
    choices = raw.get("choices")
    if allow_empty and choices == []:
        return None
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict) or choices[0].get("index", 0) != 0:
        raise ProtocolError("expected one Chat Completion choice")
    return choices[0]


class Chat:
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
        result = {**chat_body(body), "model": model, "stream": stream}
        if stream:
            result["stream_options"] = {"include_usage": True}
        return result

    @staticmethod
    async def _complete(raw):
        choice = chat_choice(raw)
        output = ChatOutput(raw)
        await output.apply(choice["message"], (choice.get("logprobs") or {}))
        return await output.finish(choice.get("finish_reason"), raw.get("usage"))

    @staticmethod
    async def _stream(response, limit, publish):
        builder, finish, usage, head = None, None, None, {}
        raw_choice = {"index": 0, "message": {"role": "assistant"}}
        msg = raw_choice["message"]
        logprobs = {}
        async for _, data in frames(response, limit):
            if data == "[DONE]":
                if builder is None or finish is None:
                    raise ProtocolError("Chat stream did not finish a choice")
                if builder.tool_indexes:
                    msg["tool_calls"] = [
                        {"id": item["call_id"], "type": "function",
                         "function": {"name": item["name"], "arguments": item["arguments"]}}
                        for item in (builder.output[i] for _, i in sorted(builder.tool_indexes.items()))
                    ]
                if logprobs:
                    raw_choice["logprobs"] = logprobs
                msg.setdefault("content", None)
                raw_choice["finish_reason"] = finish
                raw = {**head, "object": "chat.completion", "choices": [raw_choice]}
                if usage is not None:
                    raw["usage"] = usage
                return raw, await builder.finish(finish, usage)
            chunk = object_json(data)
            choice = chat_choice(chunk, allow_empty=True)
            head.update((k, v) for k, v in chunk.items() if k not in {"choices", "object", "usage"})
            if chunk.get("usage") is not None:
                usage = chunk["usage"]
            if choice is None:
                continue
            delta = choice.get("delta") or {}
            if finish is not None and (delta or choice.get("finish_reason") is not None):
                raise ProtocolError("Chat delta arrived after finish")
            if builder is None:
                builder = ChatOutput(head, publish)
            lp = choice.get("logprobs") or {}
            await builder.apply(delta, lp)
            finish = choice.get("finish_reason") or finish
            for k, v in lp.items():
                if v is not None:
                    logprobs.setdefault(k, []).extend(v)
            for k, v in delta.items():
                if v is None or k == "tool_calls":
                    continue
                if k == "audio":
                    audio = msg.setdefault(k, {})
                    for ak, av in v.items():
                        if av is not None:
                            audio[ak] = audio.get(ak, "") + av if ak in ("data", "transcript") else av
                elif k in ("content", "refusal", "reasoning_content"):
                    msg[k] = msg.get(k, "") + v
                else:
                    msg[k] = v
        raise ProtocolError("Chat stream ended without [DONE]")

    async def infer(self, body, model, upstream, account, stream, deadline, publish, services):
        payload = self._payload(body, model, stream)
        if stream:
            return await execute(upstream, "/chat/completions", payload, headers=self._headers(account, True),
                                 account=account, stream=True, services=services,
                                 consume=lambda response: self._stream(response, upstream.max_bytes, publish))
        return await execute(upstream, "/chat/completions", payload, headers=self._headers(account, False),
                             account=account, stream=False, services=services, consume=self._complete)
