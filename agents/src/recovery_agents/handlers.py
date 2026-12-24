"""Maps incoming events to signed outgoing events. No Kafka code here, which keeps the agents testable."""

import time
import uuid
from collections.abc import Callable

from . import rules
from .contracts import ACCEPTED, ADVISORY, EXCEPTION, PROPOSED, REVIEWED, OutEvent
from .graphs import analyse_exception, prompt_version, review_proposal, summarise_message
from .integrity import PAYLOAD_FIELDS, Signer, proposal_bytes, review_bytes, source_digest
from .recording import Recorder
from .runtime import AgentRuntime
from .schemas import AdvisoryDraft, ProposalDraft, ReviewDraft
from .settings import Settings

Handler = Callable[[str, dict], list[OutEvent]]
_NAMESPACE = uuid.UUID("0c8bb0b5-2f7a-4d0b-9f7e-6f7c2f7f0a52")


def stable_id(*parts: object) -> str:
    """Reprocessing an input yields the same event ID, so the gateway drops the repeat."""
    return str(uuid.uuid5(_NAMESPACE, "\x1f".join(map(str, parts))))


class Decisions:
    """Where a structured decision comes from: fixed rules, a live agent, or the recording of a live agent."""

    def __init__(self, s: Settings, runtime: AgentRuntime):
        self._s, self._runtime = s, runtime
        self._recorder = Recorder(s.recordings_dir)
        self._prompt = prompt_version(s)

    def provenance(self, used_model: bool = True) -> dict:
        live = used_model and self._s.decision_mode != "SCRIPTED"
        return {
            "modelId": self._runtime.main_model_id if live else "none",
            "promptVersion": self._prompt,
            "decisionMode": self._s.decision_mode if live else "SCRIPTED",
            "occurredAt": int(time.time() * 1000),
        }

    def get(self, identity: dict, schema, rules: Callable, live: Callable):
        if self._s.decision_mode == "SCRIPTED":
            return rules()
        # Model, prompt and skills are part of the key: a recording never stands in for a different agent.
        key = {"role": self._s.agent_role, "models": self._runtime.describe(), "prompt": self._prompt, **identity}
        if self._s.decision_mode == "RECORDED":
            return schema.model_validate(self._recorder.load(key))
        result = live()
        self._recorder.save(key, result.model_dump())
        return result


def content(event: dict) -> dict:
    return {k: event[k] for k in ("stream", "messageKey", *PAYLOAD_FIELDS, "policyRevision")}


def planner_handlers(s: Settings, runtime: AgentRuntime) -> dict[str, Handler]:
    signer, decisions = Signer(s.signing_key.get_secret_value()), Decisions(s, runtime)

    def draft(message: dict) -> ProposalDraft:
        return decisions.get(
            {"message": message},
            ProposalDraft,
            lambda: ProposalDraft(rationale=f"Process {message['messageKey']} as instructed"),
            lambda: runtime.run(summarise_message, runtime, s, message),
        )

    def on_accepted(key: str, event: dict) -> list[OutEvent]:
        if source_digest(event) != event["digest"]:
            raise ValueError("accepted event does not match its source descriptor")
        # Every binding field is copied from the source event. The model contributes the rationale only.
        fields = ("taskId", "stream", "sequence", "messageKey", *PAYLOAD_FIELDS, "digest", "policyRevision", "epoch")
        value = {
            **{k: event[k] for k in fields},
            "eventId": stable_id("proposal", event["taskId"]),
            "causationId": event["eventId"],
            "actor": s.actor,
            "rationale": draft(content(event)).rationale,
            **decisions.provenance(),
        }
        value["signature"] = signer.sign(proposal_bytes(value))
        return [OutEvent(PROPOSED, key, "message.proposed.v1", value)]

    return {ACCEPTED: on_accepted}


def reviewer_handlers(s: Settings, runtime: AgentRuntime) -> dict[str, Handler]:
    signer, decisions = Signer(s.signing_key.get_secret_value()), Decisions(s, runtime)
    policies = rules.Policies(s.contracts_dir)

    def assess(p: dict) -> tuple[ReviewDraft, bool]:
        """Returns the review and whether a model took part."""
        policy = policies.get(p["policyRevision"])
        if policy is None:
            return ReviewDraft(decision="UNCERTAIN", summary=f"Unknown policy {p['policyRevision']}"), False
        failure = rules.FAILURE[s.agent_role](p, policy)
        if failure:
            return ReviewDraft(decision="DENY", summary=failure), False
        # The planner's rationale is left out on purpose: reviews must be independent of it.
        message = content(p)
        review = decisions.get(
            {"message": message, "policy": policy},
            ReviewDraft,
            lambda: ReviewDraft(decision="ALLOW", summary="Fixed rules found no objection"),
            lambda: runtime.run(review_proposal, runtime, s, message),
        )
        return review, True

    def on_proposed(key: str, p: dict) -> list[OutEvent]:
        review, used_model = assess(p)
        value = {
            **{k: p[k] for k in ("taskId", "stream", "messageKey", "digest", "policyRevision")},
            "eventId": stable_id("review", s.agent_role, p["eventId"]),
            "proposalEventId": p["eventId"],
            "role": s.agent_role.upper(),
            "actor": s.actor,
            "decision": review.decision,
            "summary": review.summary,
            **decisions.provenance(used_model),
        }
        value["signature"] = signer.sign(review_bytes(value))
        return [OutEvent(REVIEWED, key, "message.reviewed.v1", value)]

    return {PROPOSED: on_proposed}


def exception_handlers(s: Settings, runtime: AgentRuntime) -> dict[str, Handler]:
    decisions = Decisions(s, runtime)

    def advise(request: dict) -> AdvisoryDraft:
        text = f"{request['kind']} on message {request['messageKey']}: {request['detail']}"
        return decisions.get(
            {"exception": request},
            AdvisoryDraft,
            lambda: AdvisoryDraft(explanation=text, suggestion="ESCALATE"),
            lambda: runtime.run(analyse_exception, runtime, s, request),
        )

    def on_exception(key: str, event: dict) -> list[OutEvent]:
        draft = advise({k: event[k] for k in ("exceptionId", "kind", "detail", "stream", "messageKey")})
        value = {
            **{k: event[k] for k in ("exceptionId", "stream", "messageKey")},
            "eventId": stable_id("advisory", event["eventId"]),
            "explanation": draft.explanation,
            "suggestion": draft.suggestion,
            "actor": s.actor,
            **decisions.provenance(),
        }
        return [OutEvent(ADVISORY, key, "message.advisory.v1", value)]

    return {EXCEPTION: on_exception}


def build_handlers(s: Settings, runtime: AgentRuntime) -> dict[str, Handler]:
    if s.agent_role == "planner":
        return planner_handlers(s, runtime)
    return exception_handlers(s, runtime) if s.agent_role == "exception" else reviewer_handlers(s, runtime)
