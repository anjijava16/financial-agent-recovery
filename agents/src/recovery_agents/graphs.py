"""LangGraph workflows: a bounded, grounded agent for each step, and a Deep Agent that analyses exceptions."""

import json
from collections.abc import Callable
from typing import TypedDict

from deepagents import create_deep_agent
from deepagents.backends import CompositeBackend, FilesystemBackend, StateBackend
from deepagents.middleware.filesystem import FilesystemPermission
from langchain.agents import create_agent
from langchain.agents.middleware.model_call_limit import ModelCallLimitExceededError
from langchain.agents.middleware.tool_call_limit import ToolCallLimitExceededError
from langchain.agents.structured_output import StructuredOutputError, ToolStrategy
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel

from .prompts import ANALYST, EVIDENCE_ANALYST, IMPACT_ANALYST, SYSTEM
from .runtime import AgentRuntime
from .schemas import AdvisoryDraft, ProposalDraft, ReviewDraft
from .settings import Settings
from .skills import fingerprint, load_skills

MAX_ATTEMPTS = 2
Call = tuple[str, str]


def data_block(value: object) -> str:
    # Angle brackets are escaped so message content cannot close the <data> block.
    text = json.dumps(value, sort_keys=True, ensure_ascii=False).replace("<", "\\u003c")
    return f"<data>{text}</data>"


def prompt_version(s: Settings) -> str:
    skills = [x.body for x in load_skills(s.skills_dir / s.agent_role)]
    own = [ANALYST, EVIDENCE_ANALYST, IMPACT_ANALYST] if s.agent_role == "exception" else [SYSTEM[s.agent_role]]
    return f"{s.agent_role}@{fingerprint(*own, *skills)}"


def successful_calls(messages: list) -> set[Call]:
    """(tool, argument) pairs that really returned a result in this run."""
    answered = {m.tool_call_id for m in messages if isinstance(m, ToolMessage) and m.status == "success"}
    calls = [c for m in messages if isinstance(m, AIMessage) for c in m.tool_calls if c["id"] in answered]
    return {(c["name"], str(value)) for c in calls for value in c["args"].values()}


class State(TypedDict, total=False):
    request: dict
    attempts: int
    error: str | None
    draft: BaseModel | None


def grounded_agent(
    runtime: AgentRuntime,
    s: Settings,
    tools: list,
    schema: type[BaseModel],
    problem: Callable[[BaseModel, set[Call]], str | None],
    fallback: BaseModel | None,
):
    """act -> check, one retry, then the fallback. Without a fallback the event fails instead."""
    skills = "\n\n".join(skill.body for skill in load_skills(s.skills_dir / s.agent_role))
    agent = create_agent(
        model=runtime.model(),
        tools=tools,
        system_prompt=f"{SYSTEM[s.agent_role]}\n\n{skills}",
        middleware=runtime.budget(),
        response_format=ToolStrategy(schema, handle_errors=False),
        name=f"{s.agent_role}-agent",
    )

    async def act(state: State, config) -> State:
        content = data_block(state["request"])
        if state.get("error"):
            content += f"\nYour previous answer was unusable: {state['error']}. Start again."
        attempts = state.get("attempts", 0) + 1
        try:
            result = await agent.ainvoke({"messages": [HumanMessage(content)]}, config)
        except (StructuredOutputError, ModelCallLimitExceededError, ToolCallLimitExceededError) as e:
            return {"draft": None, "error": type(e).__name__, "attempts": attempts}
        draft = result.get("structured_response")
        error = "no structured answer" if draft is None else problem(draft, successful_calls(result["messages"]))
        return {"draft": draft, "error": error, "attempts": attempts}

    def give_up(state: State) -> State:
        if fallback is None:
            raise RuntimeError(f"{s.agent_role} agent returned no valid answer: {state['error']}")
        return {"draft": fallback.model_copy(update={"summary": f"No valid review: {state['error']}"[:500]})}

    def route(state: State) -> str:
        if state["error"] is None:
            return END
        return "act" if state["attempts"] < MAX_ATTEMPTS else "give_up"

    graph = StateGraph(State)
    graph.add_node("act", act)
    graph.add_node("give_up", give_up)
    graph.add_edge(START, "act")
    graph.add_conditional_edges("act", route, ["act", "give_up", END])
    graph.add_edge("give_up", END)
    return graph.compile(name=s.agent_role)


async def summarise_message(runtime: AgentRuntime, s: Settings, message: dict, config: dict) -> ProposalDraft:
    async with runtime.tools() as tools:
        graph = grounded_agent(runtime, s, tools, ProposalDraft, lambda draft, calls: None, None)
        return (await graph.ainvoke({"request": message}, config | {"recursion_limit": 40}))["draft"]


def required_calls(role: str, proposal: dict) -> set[Call]:
    needed = {("get_policy", str(proposal["policyRevision"]))}
    if role == "risk":
        needed |= {("lookup_counterparty", proposal["debtorRef"]), ("lookup_counterparty", proposal["creditorRef"])}
    return needed


async def review_proposal(runtime: AgentRuntime, s: Settings, message: dict, config: dict) -> ReviewDraft:
    needed = required_calls(s.agent_role, message)

    def problem(draft: ReviewDraft, calls: set[Call]) -> str | None:
        # Only an approval has to prove its homework: a refusal or doubt is always safe.
        skipped = sorted(f"{tool}({argument})" for tool, argument in needed - calls)
        return f"ALLOW without consulting {', '.join(skipped)}" if draft.decision == "ALLOW" and skipped else None

    unsure = ReviewDraft(decision="UNCERTAIN", summary="No valid review")
    async with runtime.tools() as tools:
        graph = grounded_agent(runtime, s, tools, ReviewDraft, problem, unsure)
        return (await graph.ainvoke({"request": message}, config | {"recursion_limit": 40}))["draft"]


def exception_analyst(runtime: AgentRuntime, s: Settings, tools: list):
    """Deep Agent: three models, MCP tools, and a skill that is read on demand from a read-only directory."""
    by_name = {t.name: t for t in tools}
    pick = lambda *names: [by_name[n] for n in names if n in by_name]  # noqa: E731
    return create_deep_agent(
        model=runtime.model(),
        tools=tools,
        system_prompt=ANALYST,
        skills=["/skills/"],
        backend=CompositeBackend(
            default=StateBackend(),
            routes={"/skills/": FilesystemBackend(root_dir=s.skills_dir / "exception", virtual_mode=True)},
        ),
        permissions=[FilesystemPermission(operations=["write"], paths=["/skills/**"], mode="deny")],
        middleware=runtime.budget(),
        subagents=[
            {
                "name": "evidence-analyst",
                "description": "Finds out what happened. Give it the exceptionId and kind.",
                "system_prompt": EVIDENCE_ANALYST,
                "tools": pick("get_exception_evidence", "describe_exception"),
                "model": runtime.model("evidence-analyst"),
                "middleware": runtime.budget(),
            },
            {
                "name": "impact-analyst",
                "description": "Explains the consequences of each possible resolution. Give it the facts found so far.",
                "system_prompt": IMPACT_ANALYST,
                "tools": pick("describe_resolution"),
                "model": runtime.model("impact-analyst"),
                "middleware": runtime.budget(),
            },
        ],
        response_format=ToolStrategy(AdvisoryDraft),
        name="exception-analyst",
    )


async def analyse_exception(runtime: AgentRuntime, s: Settings, exception: dict, config: dict) -> AdvisoryDraft:
    async with runtime.tools() as tools:
        agent = exception_analyst(runtime, s, tools)
        messages = [HumanMessage(f"Explain this exception.\n{data_block(exception)}")]
        result = await agent.ainvoke({"messages": messages}, config | {"recursion_limit": 100})
    if result.get("structured_response") is None:
        raise RuntimeError("deep agent finished without a structured advisory")
    return AdvisoryDraft.model_validate(result["structured_response"])
