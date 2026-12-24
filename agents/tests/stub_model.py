"""An OpenAI-compatible endpoint with canned behaviour, used only by the tests.

It lets the LIVE path run for real, including tool calls, sub-agents and structured output, without a model.
It holds no state: each reply depends only on the conversation it is sent, as with a real model.
"""

import json
import re
import uuid

from fastapi import FastAPI, Request


def _text(message: dict) -> str:
    content = message.get("content") or ""
    return content if isinstance(content, str) else json.dumps(content)


def _field(name: str, text: str) -> str:
    found = re.search(rf'"{name}":\s*"?([^",}}]+)"?', text.replace('\\"', '"'))
    return found[1] if found else ""


def decide(body: dict) -> tuple[str, dict] | str:
    offered = {t["function"]["name"] for t in body.get("tools", [])}
    messages = body["messages"]
    calls = [c["function"] for m in messages for c in m.get("tool_calls") or []]
    called = [c["name"] for c in calls]
    results = " ".join(_text(m) for m in messages if m["role"] == "tool").replace('\\"', '"')
    request = " ".join(_text(m) for m in messages if m["role"] == "user")

    if "ProposalDraft" in offered:
        return "ProposalDraft", {"rationale": f"{_field('debtorRef', request)} pays {_field('creditorRef', request)}"}
    if "ReviewDraft" in offered:
        creditor = _field("creditorRef", request)
        if creditor == "PROSE":
            return "Approved by both reviewers."
        if creditor == "LAZY":  # approves without doing its homework
            return "ReviewDraft", {"decision": "ALLOW", "summary": "looks fine"}
        if "get_policy" not in called:
            return "get_policy", {"revision": int(_field("policyRevision", request))}
        parties = [_field("debtorRef", request), creditor]
        if "lookup_counterparty" in offered and called.count("lookup_counterparty") < 2:
            return "lookup_counterparty", {"reference": parties[called.count("lookup_counterparty")]}
        status = [s for s in ("closed", "under_review", "unknown") if f'"status":"{s}"' in results.replace(": ", ":")]
        if status:
            return "ReviewDraft", {"decision": "DENY" if status[0] == "closed" else "UNCERTAIN", "summary": status[0]}
        return "ReviewDraft", {"decision": "ALLOW", "summary": "policy and parties checked"}
    if "AdvisoryDraft" in offered:
        if called.count("task") == 0:
            text = f"exceptionId: {_field('exceptionId', request)} kind: {_field('kind', request)}"
            return "task", {"description": text, "subagent_type": "evidence-analyst"}
        if called.count("task") == 1:
            return "task", {"description": "Compare the resolutions", "subagent_type": "impact-analyst"}
        suggestion = "COMPENSATE" if "differs: amount_minor" in results else "ESCALATE"
        return "AdvisoryDraft", {"explanation": f"Found: {results[-400:]}", "suggestion": suggestion}
    if "get_exception_evidence" in offered:
        if not called:
            found = re.search(r"exceptionId: (\d+)", request)
            return "get_exception_evidence", {"exception_id": int(found[1])}
        if "describe_exception" not in called:
            return "describe_exception", {"kind": re.search(r"kind: ([A-Z_]+)", request)[1]}
        fields = re.search(r'"differingFields":\s*\[([^\]]*)\]', results)
        return f"differs: {fields[1].replace(chr(34), '') if fields else 'unknown'}"
    if "describe_resolution" in offered and not called:
        return "describe_resolution", {"resolution": "COMPENSATE"}
    return "Compensating keeps the old effect as history."


def create_stub() -> FastAPI:
    app = FastAPI()
    app.state.models = []

    @app.post("/v1/chat/completions")
    async def complete(request: Request) -> dict:
        body = await request.json()
        app.state.models.append(body["model"])
        answer = decide(body)
        message: dict = {"role": "assistant", "content": answer if isinstance(answer, str) else None}
        if not isinstance(answer, str):
            call = {"name": answer[0], "arguments": json.dumps(answer[1])}
            message["tool_calls"] = [{"id": f"call_{uuid.uuid4().hex[:12]}", "type": "function", "function": call}]
        finish = "tool_calls" if message.get("tool_calls") else "stop"
        return {
            "id": "stub", "object": "chat.completion", "created": 0, "model": body["model"],
            "choices": [{"index": 0, "message": message, "finish_reason": finish}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 10, "total_tokens": 110},
        }  # fmt: skip

    return app
