# financial-agent-recovery

Two agents have approved a payment when the worker handling it dies. A second worker takes over. It finds two proposals
for the same message, three reviews, and a checkpoint that says the work is already done.

Which effect belongs in the ledger? Which of those approvals still count? And how would you prove it afterwards?

This repository is a working answer. Agents recommend, a deterministic gateway decides, and a reconciler shows that every
accepted message has exactly one correct and authorised effect. It accompanies the paper *Integrity-Preserving Failure
Recovery in Event-Driven Multi-Agent Financial Messaging Systems*.

> All messages are synthetic. Nothing here connects to a payment network, and no compliance with any financial standard is
> claimed.

**Contents:** [Big picture](#1-the-big-picture) · [Stack](#2-technology-and-why-it-is-here) ·
[One message, start to finish](#3-one-message-from-start-to-finish) · [Four controls](#4-the-four-controls) ·
[Failover](#5-failover-step-by-step) · [Reconciliation](#6-reconciliation-and-exceptions) · [Agents](#7-the-agents) ·
[Agent platform](#8-the-agent-platform) · [Data model](#9-data-model-and-events) · [Run it](#10-run-it) ·
[Evaluation](#11-evaluation) · [Failure modes](#12-what-happens-when-something-fails) · [Security](#13-security) ·
[Extend it](#14-extending-the-system) · [Tests](#15-tests-and-what-has-been-verified) · [Reference](#16-reference)

---

## 1. The big picture

```mermaid
flowchart LR
    U([Client]) -->|REST| I[intake-service]

    subgraph BUS [Confluent Kafka and Schema Registry]
        T1[[message.accepted]]
        T2[[message.proposed]]
        T3[[message.reviewed]]
        T4[[message.outcome]]
        T5[[message.exception]]
        T6[[message.advisory]]
    end

    subgraph AGENTS [Agents: FastAPI, LangGraph, Deep Agents]
        P[Intake planner]
        V[Validation]
        R[Risk]
        E[Exception analyst]
    end

    I --> J[(Source journal)]
    I --> T1 --> P --> T2
    T2 --> V --> T3
    T2 --> R --> T3
    T2 & T3 --> G[commit-gateway]
    G ==>|only writer| L[(Effect ledger)]
    G --> T4
    J & L --> C[reconciliation-service]
    C -->|repair| T1
    C --> T5 --> E --> T6
    H([Operator]) -->|resolve, reassess| C
    T6 -.-> H
```

The three services are Spring Boot. Beside the agents runs the agent platform: a LiteLLM model gateway, an MCP tool
server, the OPA policy engine and Arize Phoenix for traces.

Four rules shape everything else:

1. **Agents have no authority.** They cannot write effects, not even by mistake. Only the gateway's database role may insert
   into the ledger.
2. **Approval means something exact.** It is a signature over this task, this proposal, this content and this policy. An
   approval for anything else is not evidence.
3. **Authority has a time.** Whoever writes must be the owner at the moment of the write, not a moment earlier.
4. **Progress is not proof.** A checkpoint is a hint. Completeness is shown by comparing what was accepted with what was
   committed.

## 2. Technology, and why it is here

| Layer | Choice | Reason |
|---|---|---|
| Event services | Java 21, Spring Boot 4.2, Spring for Apache Kafka | Transactions and locking where correctness depends on them |
| Broker | Confluent Platform 8.4 (Kafka 4.4) | Durable, replayable, transactional |
| Contracts | Avro and Confluent Schema Registry | Evidence is stored as bytes and must be readable years later |
| State | PostgreSQL 17 | Journal, ownership, evidence and ledger in one transactional system |
| Signatures | Ed25519 | Small, fast, no parameters to get wrong; built into Java and Python |
| Agent service | Python, FastAPI | One process per agent |
| Orchestration | LangGraph | Explicit steps, one retry, a defined way to give up |
| Exception analysis | Deep Agents | Investigates with sub-agents, on three models |
| Model gateway | LiteLLM | One API; provider keys in one place |
| Models | Claude, Azure OpenAI, gpt-oss-120b | Validation and risk run on different model families |
| Tools | FastMCP server | Authenticated and authorised on the server |
| Skills | `SKILL.md` files | An agent's method, as reviewable text |
| Governance | Open Policy Agent | Who may use which tool, model and topic |
| Observability | Arize Phoenix, Prometheus, Grafana | Traces, tokens, denials, lag |

**Left out on purpose:** a vector database (tools look things up by exact key, not by similarity), agent memory (a reviewer
influenced by earlier messages is not independent), Temporal and Redis (Kafka and PostgreSQL already provide the durability
this design reasons about), and automatic model failover (it could quietly give both reviewers the same model).

## 3. One message, from start to finish

```mermaid
sequenceDiagram
    autonumber
    participant U as Client
    participant I as intake-service
    participant P as Planner
    participant V as Validation
    participant R as Risk
    participant G as commit-gateway
    participant DB as PostgreSQL

    U->>I: POST /api/messages
    I->>DB: journal row, signed digest, outbox row (one transaction)
    I-->>U: 202 with sequence and digest
    I->>P: message.accepted (epoch 1, policy 1)
    P->>P: recompute the digest, copy the fields, add a summary
    P->>V: message.proposed (signed)
    P->>R: message.proposed (signed)
    P->>G: message.proposed (signed)
    V->>G: message.reviewed: ALLOW (signed)
    R->>G: message.reviewed: ALLOW (signed)
    G->>DB: BEGIN, lock ownership and policy
    G->>G: source, epoch, policy, both reviews
    G->>DB: effect, evidence, checkpoint, outbox, COMMIT
    G->>U: message.outcome: COMMITTED
```

- **The model never touches the content.** The planner copies amount, parties and digest from the accepted event. The model
  only adds a comment. If the accepted event does not match its own digest, the planner refuses it.
- **Reviews may arrive before the proposal.** They come through different topics and wait in an inbox.
- **Everything that authorises the effect is checked in the transaction that writes it.** Nothing can change in between.

## 4. The four controls

The paper studies four controls, separately and together. Each can be switched off for experiments.

### D: source digest

When a message is accepted, intake computes a descriptor over stream, sequence, key and content, and signs it:

```
h = SHA-256( "source.v1" ‖ stream ‖ sequence ‖ key ‖ debtor ‖ creditor ‖ amount ‖ currency ‖ lifecycle )
```

Every field is preceded by its length. Without that, `("ab","c")` and `("a","bc")` would produce the same bytes, and two
different messages the same hash. Amounts are integers in minor units, never floating point.

At commit the gateway checks that the journal row still matches its signed descriptor, that the proposal carries the same
digest, and that the proposal's *content* hashes to it.

Java and Python both implement this format. `contracts/vectors/integrity.json` holds shared test vectors, including a
name with an umlaut, so they cannot drift apart unnoticed.

### F: epoch fencing

Each stream has one owner and an epoch that rises with every takeover. A proposal carries the epoch it was made under. If the
epoch has moved on, the proposal is rejected as `STALE_EPOCH`.

The important part is *when* it is checked. The gateway holds a shared lock on the ownership row until its transaction ends.
A takeover needs the exclusive lock and has to wait. An old owner can therefore never slip a write in after losing its role.

### A: approval binding

A review counts only if all of this is true:

```
signature valid  ∧  actor pinned to this role  ∧  same task  ∧  same proposal
                 ∧  same digest  ∧  current policy  ∧  decision = ALLOW
```

| Reason recorded | What it caught |
|---|---|
| `WRONG_TASK`, `WRONG_PROPOSAL` | An approval meant for something else, or for an older attempt |
| `WRONG_DIGEST` | The reviewer saw different content |
| `WRONG_POLICY` | Reviewed under rules that no longer apply |
| `UNAUTHENTICATED_REVIEW` | Changed after signing, unknown signer, or a signer claiming another role |

**A denial is final.** Repairs create new attempts, and a language model may answer differently the second time. Without a
rule against it, the system would keep asking until someone said yes. So a valid denial of any attempt blocks all later ones
(`EARLIER_DENIAL`) until the policy changes or a named person asks for reassessment.

This rule came out of testing: the fault injector showed a denied message being committed on its second attempt.

### R: reconciliation

The journal says what should exist. The ledger says what does. The reconciler compares the two and never looks at the
checkpoint. [Section 6](#6-reconciliation-and-exceptions) covers it.

## 5. Failover, step by step

```mermaid
sequenceDiagram
    autonumber
    participant A as Gateway A
    participant DB as PostgreSQL
    participant B as Gateway B
    participant C as Reconciler
    participant P as Planner

    Note over A,DB: A owns stream eu-1, epoch 4
    P->>A: proposal p1 (epoch 4)
    A--xA: crashes before the reviews arrive
    Note over DB: lease runs out after 15 s
    B->>DB: take over: owner B, epoch 5
    P->>B: reviews for p1 (redelivered by Kafka)
    B->>B: p1 has epoch 4, current is 5
    B->>DB: p1 REJECTED: STALE_EPOCH
    C->>DB: compare journal and ledger
    C->>P: message.accepted, attempt 2 (epoch 5)
    P->>B: proposal p2 (epoch 5), reviewed again
    B->>DB: one effect, epoch 5
```

What if A was only slow, not dead? It wakes up, tries to commit, finds that it no longer owns the stream, and stops. The
lease decides when a takeover may *start*. It is not what makes a write safe; the lock and the epoch are. A clock that runs
wrong can cause an unnecessary takeover, not a wrong effect.

Later takeovers do not make old commits look wrong. `epoch_history` and `policy_history` record when each value was active,
and every effect is judged by the values at its own commit time.

## 6. Reconciliation and exceptions

For the accepted messages J and the live effects L, a stream is complete when each message has exactly one effect with the
same content and valid evidence, and L contains nothing else.

| Finding | Meaning | Reaction |
|---|---|---|
| `MISSING` | Accepted, no effect | New attempt through the full review, at most 5 |
| `DENIED` | Refused under the current policy | None. It waits for a person or a new policy |
| `WRONG_CONTENT` | Effect differs from the source | **Halt** |
| `STALE_AUTHORITY`, `STALE_POLICY` | Written under an epoch or policy that was not active | **Halt** |
| `UNBOUND_APPROVAL` | Stored reviews do not authorise this effect | **Halt** |
| `EXTRA_EFFECT` | No accepted source | **Halt** |
| `SOURCE_TAMPERED` | Journal row does not match its signature | **Halt** |

The reconciler does not trust the gateway's word. It decodes the stored proposal and reviews and verifies every signature
again.

**Halt** means: no further commits on this stream, one exception per problem, and an event for the exception analyst. Other
streams continue. A person then decides:

```mermaid
stateDiagram-v2
    [*] --> OPEN: conflict found, stream halted
    OPEN --> RESOLVED: ACCEPT_AS_IS
    OPEN --> RESOLVED: COMPENSATE
    RESOLVED --> [*]: no open conflict left, stream resumes
    note right of OPEN: the analyst's advisory arrives here
```

- `ACCEPT_AS_IS`: the effect stands, and the finding is not raised again.
- `COMPENSATE`: the effect is marked as superseded and stays in the ledger as history. The source message goes through review
  again.

Nothing is overwritten or deleted, and name and reason are stored with the decision.

## 7. The agents

| | Intake planner | Validation | Risk | Exception analyst |
|---|---|---|---|---|
| Built as | LangGraph agent | LangGraph agent | LangGraph agent | Deep Agent |
| Reads | `message.accepted` | `message.proposed` | `message.proposed` | `message.exception` |
| Writes | `message.proposed` | `message.reviewed` | `message.reviewed` | `message.advisory` |
| Model | Claude | gpt-oss-120b | Azure OpenAI | Claude, plus the two others for sub-agents |
| Tools | `get_policy` | `get_policy` | `get_policy`, `lookup_counterparty` | `get_exception_evidence`, `describe_exception`, `describe_resolution` |
| Signs | yes | yes | yes | no, advice has no authority |
| Model calls, tool calls, seconds | 4, 3, 90 | 5, 4, 90 | 6, 8, 90 | 12, 16, 240 |

### How a reviewer decides

```mermaid
flowchart TB
    S([message.proposed]) --> F{Fixed rules}
    F -->|fail| D1[DENY<br/>no model involved]
    F -->|pass| A[Agent: model, tools and skill]
    A --> Q{Homework check}
    Q -->|DENY or UNCERTAIN| OK[use the answer]
    Q -->|ALLOW, all lookups done| OK
    Q -->|ALLOW, lookups missing| A
    Q -->|second failure| UN[UNCERTAIN]
    D1 & OK & UN --> SG[sign] --> O([message.reviewed])
```

- **Fixed rules come first.** Digest, currency, lifecycle, limit and block list are plain code. A model is not even asked about
  a message that fails them, so no wording can talk it into an exception.
- **An approval has to show its homework.** Before an ALLOW counts, code checks that the reviewer really looked up this policy
  revision and, for risk, *both* counterparties, in this run. An approval from memory becomes `UNCERTAIN`.
- **Refusing is always accepted.** DENY and UNCERTAIN need no proof, because they are safe.
- **The reviewer does not see the planner's comment.** Otherwise one persuasive text could sway both reviews.

### Exception analyst

```mermaid
flowchart LR
    X([message.exception]) --> M{{Analyst<br/>Claude}}
    M -->|task| E[evidence-analyst<br/>gpt-oss-120b]
    M -->|task| I[impact-analyst<br/>Azure OpenAI]
    M -->|read_file| S[/exception-resolution SKILL.md/]
    E -->|MCP| L[get_exception_evidence]
    I -->|MCP| D[describe_resolution]
    M --> A([message.advisory])
```

It reads the source, the effect, the differing fields and every review through a database role that can only `SELECT`. It
explains what happened and suggests `ACCEPT_AS_IS`, `COMPENSATE` or `ESCALATE`. It has no tool to resolve anything.

### Three ways to decide

| `DECISION_MODE` | Decision comes from | Use it for |
|---|---|---|
| `SCRIPTED` | Fixed rules only | Checking an installation, CI |
| `LIVE` | The agents above | Real use, live-model experiments |
| `RECORDED` | The saved result of a LIVE run | Identical decisions across configurations |

The mode is covered by each review's signature. Decisions made by a fixed rule are marked `SCRIPTED` even in a LIVE run,
because no model was involved.

## 8. The agent platform

### Model gateway (LiteLLM)

Agents ask for a job such as `risk-review`. `deploy/litellm/config.yaml` decides which deployment does it. Provider keys exist
only in that container. A test checks that both sides use the same names and that validation and risk stay on different
providers. There is no failover between models: if one is down, the message waits and is repaired later.

### Tools (MCP)

A FastMCP server over streamable HTTP. Every agent has its own token. The server shows an agent only its own tools, checks
again on each call, validates inputs and writes an audit line without argument values.

### Skills

`agents/skills/<agent>/<skill>/SKILL.md` describes how each job is done. The risk skill, for example, says that a counterparty
under review means UNCERTAIN, not DENY. `promptVersion` in every event is a hash of prompt and skills, so a changed sentence
is visible in the data.

### Governance (OPA)

`governance/data.json` lists what each agent may do: tools, models, topics and budgets. Anything else is denied, and if OPA does
not answer, nothing is allowed. The policy tests state the rules that matter most:

- No agent can publish `message.outcome`, `message.accepted` or `message.exception`.
- The planner cannot publish a review of its own proposal.
- Reviewers cannot read ledger evidence.

### Observability

Phoenix (http://localhost:6006) shows graph nodes, sub-agents, model calls and tools under the Kafka event that caused them.
Prometheus and Grafana (profile `monitoring`) show run times, tokens, tool calls, denials and consumer lag. `GET /v1/agent`
describes an agent's models, tools, skills and budgets.

### Evaluating a reviewer

```bash
./scripts/compose.sh run --rm risk-agent python -m recovery_agents.evaluate \
  --cases /app/evals/messages.jsonl --repeats 5 --max-false-approvals 0
```

This uses the mode set in `.env`, so switch to LIVE first. It reports accuracy, false approvals, uncertain answers, errors and
agreement between repeats, and exits non-zero when a limit is broken. In SCRIPTED mode four risk cases fail
on purpose: closed, reviewed and unknown accounts are only noticed by an agent that looks them up. The nine cases are a start; add your own.

## 9. Data model and events

```mermaid
erDiagram
    source_journal ||--o| effect_ledger : "message_key, one live effect"
    source_journal ||--o{ proposal_inbox : "attempts"
    effect_ledger ||--|{ effect_evidence : "authorised by"
    effect_evidence }|--|| review_inbox : ""
    stream_ownership ||--|{ epoch_history : ""
    effect_ledger ||--o{ recovery_exception : ""
    source_journal ||--o{ repair_request : ""
    source_journal {
        text stream PK
        bigint sequence PK
        text message_key UK
        text digest
        text manifest_signature
    }
    effect_ledger {
        bigint id PK
        text message_key
        text digest
        bigint epoch
        int policy_revision
        timestamptz committed_at
        bigint superseded_by
    }
    stream_ownership {
        text stream PK
        bigint epoch
        text owner
        timestamptz lease_until
        boolean halted
    }
```

A partial unique index allows only one live effect per message, whatever the application does.

### Who may write what

| Database role | Journal | Ownership | Ledger | Exceptions |
|---|---|---|---|---|
| `intake` | insert | create stream | – | – |
| `gateway` | read | epoch, owner, lease | **insert** | – |
| `reconciler` | read | halt flag | mark as superseded | insert, update |
| `analyst` (MCP server) | read | – | read | read |

No service role can change or delete a journal row, and a test tries each of them.

### Events

| Topic | Written by | Notable fields |
|---|---|---|
| `message.accepted` | intake, reconciler | content, digest, epoch, policy, attempt |
| `message.proposed` | planner | the same content, rationale, signature |
| `message.reviewed` | validation, risk | proposal, digest, policy, decision, signature |
| `message.outcome` | gateway | `COMMITTED`, `REJECTED` or `DENIED`, with reasons |
| `message.exception` | reconciler | kind, detail |
| `message.advisory` | exception analyst | explanation, suggestion |

The Kafka key is the stream, so one stream is one ordering domain. Applications cannot register schemas; the `registrar` job
does that.

## 10. Run it

You need Docker with Compose, about 8 GB of memory for Docker, and [uv](https://docs.astral.sh/uv/).
The [smoke test](scripts/smoke.sh) also requires Bash, `curl`, and `python3` on the host.

### Step 1: check the installation, no model keys

```bash
cp .env.example .env                                        # replace every change-me value
uv run --project agents python scripts/generate_keys.py     # one signing key per identity
./scripts/compose.sh up -d --build
./scripts/smoke.sh
```

The script sends three messages: two should commit, and one over the limit should be denied. This is scripted mode, which
proves the plumbing, not the agents.

### Step 2: turn the agents on

In `.env`:

```bash
DECISION_MODE=LIVE
COMPOSE_PROFILES=live,monitoring
ANTHROPIC_API_KEY=...
AZURE_OPENAI_API_KEY=...        # plus endpoint, deployment and API version
GPT_OSS_BASE_URL=...            # any OpenAI-compatible server with gpt-oss-120b
GPT_OSS_API_KEY=...
```

```bash
./scripts/compose.sh up -d --build
set -a; . ./.env; set +a
curl -X POST localhost:8088/api/messages -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  -d '{"stream":"eu-1","messageKey":"M-1","debtorRef":"ACCT-1","creditorRef":"ACCT-2","amountMinor":12500,"currency":"EUR"}'
curl -H "X-API-Key: $API_KEY" localhost:8089/api/streams/eu-1/report
```

Try `ACCT-4` (under review), `ACCT-5` (closed) or an unknown reference as creditor to see the risk agent use its tools.

### Step 3: break something

```bash
./scripts/compose.sh kill commit-gateway      # send a few messages while it is down
./scripts/compose.sh up -d commit-gateway
```

Watch the report: messages are missing at first. After the lease and the grace period they are repaired under a new epoch.

### Operating it

| Call (port 8089) | Purpose |
|---|---|
| `GET /api/streams/{stream}/report` | Compare journal and ledger now, without changing anything |
| `POST /api/streams/{stream}/reconcile` | Run reconciliation now |
| `GET /api/exceptions` | Open exceptions |
| `POST /api/exceptions/{id}/resolve` | `{"resolution":"COMPENSATE","person":"…","note":"…"}` |
| `POST /api/messages/{key}/reassess` | `{"person":"…","reason":"…"}` after a denial or exhausted repairs |
| `POST /api/policy` | `{"revision":2,"person":"…"}` activates a policy |

## 11. Evaluation

```bash
cd agents && uv sync && . .venv/bin/activate && cd ..
python -m evaluation.reference_model       # 15 cases x 16 configurations
./scripts/ablation.sh 5                    # live fault injection, five repeats in random order
python -m evaluation.load --messages 500   # throughput and latency; needs API_KEY and LEDGER_DSN
```

**Reference model.** It reproduces every row published in the paper's Table 2 (controls in the order D, F, A, R):

| Controls | Complete | Halted | Missing | Wrong | Stale | Unbound |
|---|---|---|---|---|---|---|
| `0000` | 4 | 0 | 3 | 3 | 2 | 6 |
| `0010` | 10 | 0 | 2 | 2 | 1 | 0 |
| `1101` | 9 | 6 | 6 | 1 | 0 | 5 |
| `1110` | 12 | 0 | 2 | 1 | 0 | 0 |
| `1111` | 14 | 1 | 1 | 1 | 0 | 0 |

The cases were built around the controls, so this shows that the mechanisms work, not how often such faults occur.

**Live fault injection.** `evaluation/live.py` takes the place of the agents and injects 14 cases into the running services:
altered content, old epochs, forged bindings, lost, repeated and reordered events, a genuine denial, and a wrong effect that is
already in the ledger. `--disturb` runs a command such as a gateway restart in the middle.

**Independent oracle.** `evaluation/oracle.py` judges each run with its own hashing, signature checks and SQL, and shares no code
with the services.

Live results and Table 2 do not measure quite the same thing. Read [docs/PAPER_MAPPING.md](docs/PAPER_MAPPING.md) before you put
them side by side.

## 12. What happens when something fails

| Failure | Behaviour |
|---|---|
| Agent crashes mid-event | Its Kafka transaction aborts, and the event is processed again with the same event ID |
| Agent or model stays down | Messages stay missing and are repaired every `REPAIR_INTERVAL`; after `MAX_ATTEMPTS` a person is asked |
| Gateway crashes | Another instance takes over with a new epoch |
| Gateway pauses and wakes up | Its commit fails the ownership check |
| Kafka is down | Intake still accepts messages; the outbox drains later |
| Database is down | Consumers wait without limit; nothing is dead-lettered |
| OPA or MCP server is down | No approvals are produced. Affected messages are repaired later |
| Wrong effect in the ledger | The stream halts for a person |

`GRACE` must be longer than a normal round trip through the agents. If it is too short, healthy messages are repaired while still
in progress. That is safe, but live models cost money. See [docs/OPERATIONS.md](docs/OPERATIONS.md) for the production checklist
and alert queries.

## 13. Security

- **What signatures prove.** Which key produced a review, and that nobody changed it. They do not prove the review is wise.
- **What a compromised agent could do.** Sign wrong reviews for its own role. It cannot act for another role, write effects or
  change the journal. An effect needs both reviewers.
- **Prompt injection.** Message text is wrapped so it cannot close its data block, fixed rules run first, and an approval must do
  its lookups. A model could still be talked into a wrong ALLOW, which is one reason the two reviewers use different models.
- **Dry runs return no signature.** A signed review is authority, so `/v1/dry-run` removes it.
- **Keys.** Each container receives only its own key and token. `generate_keys.py` is for local use; production keys belong in a
  secret manager or HSM. The compose file has no TLS.
- **Not covered.** Byzantine database administrators, consensus between databases, and time-limited signing keys. Removing an actor
  makes its older evidence unverifiable, and the reconciler will report that.

## 14. Extending the system

**Add a required reviewer.** Add the role to `settings.py`, `models.yaml`, `governance/data.json`, `rules.py` and `agents/skills`,
create its key and actor entry, and extend `required-roles` in both Java services.

**Add a policy revision.** Add `contracts/policies/3.json`, deploy, then activate it with `POST /api/policy`. Proposals made under the
old one are rejected as stale and repaired.

**Add a tool.** Write a function with `@server.tool` and grant it in `governance/data.json`. If an ALLOW should depend on it, add it to
`required_calls` in `graphs.py`.

**Change a model.** Edit `deploy/litellm/config.yaml`. If the provider changes, update `agents/config/models.yaml` too.

## 15. Tests, and what has been verified

```bash
mvn verify                             # database tests need TEST_DB_URL (superuser, disposable database)
opa test governance
cd agents && uv sync && uv run pytest  # no Docker needed
cd .. && uv run --project agents python -m pytest evaluation/tests
```

The database tests run each service under its own restricted role and include concurrent takeover, forged evidence and
overlapping repairs. The agent tests run the LIVE path with a real MCP server, policy engine, Deep Agent and Kafka transactions;
only the model is a stub.

| Verified | Not yet verified |
|---|---|
| Java logic with JUnit on PostgreSQL 16, under restricted roles | `mvn verify` and the Docker builds: the build environment had no access to Maven Central or Docker Hub |
| Spring and Kafka classes, type-checked against the official sources | Startup of the Spring Boot applications |
| Fault injection, including a gateway crash, judged by the oracle: no invalid effect was committed | The same on a multi-broker cluster, and any performance figures |
| LIVE agents through a real LiteLLM proxy, OPA and MCP server, including analysis of a real ledger conflict | Real Claude, Azure OpenAI and gpt-oss-120b answers |

In the end-to-end runs a small bridge stood in for the Spring Kafka listeners. The CI workflow covers the first two gaps on your
first push.

## 16. Reference

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `DECISION_MODE` | `SCRIPTED` | `SCRIPTED`, `LIVE` or `RECORDED` |
| `GRACE` | `PT60S` | How long a message may be in progress before it counts as missing |
| `REPAIR_INTERVAL` | `PT2M` | Pause between attempts for one message |
| `CONTROLS` | `1111` | Active controls in the order D, F, A, R |
| `ALLOW_REDUCED_CONTROLS` | `false` | Must be `true` for anything but `1111`; for experiments only |
| `COMPOSE_PROFILES` | – | `live`, `monitoring`, `gpu` |

`LEASE` (15 s) and `MAX_ATTEMPTS` (5) are settings of the services; add them to `compose.yaml` to change them.

### Layout

```
contracts/      Avro schemas, policies, shared test vectors
services/       Java, root package com.finance.recovery
  common/                 integrity rules, signatures, outbox, Kafka error handling
  intake-service/         journal and signed descriptors
  commit-gateway/         ownership, commit rule, the only ledger writer
  reconciliation-service/ comparison, repairs, exceptions, operator API
agents/
  src/recovery_agents/    agents, runtime, signatures, governance client
    mcp_server/           tool server
  config/ skills/ knowledge/ evals/
governance/     OPA policy, grants and budgets, policy tests
evaluation/     reference model, fault injector, oracle, load generator
deploy/         database migrations and roles, Dockerfiles, LiteLLM, monitoring, Kubernetes
docs/           paper mapping, operations
```

### Troubleshooting

| Symptom | Likely cause |
|---|---|
| `LIVE mode needs …` | The named variable is empty in `.env` |
| Every proposal is `UNAUTHENTICATED_PROPOSAL` | Keys were generated again without restarting the services |
| Many repairs, few failures | `GRACE` is shorter than your agents need |
| Many `UNCERTAIN` reviews | Read `summary` in `message.reviewed`: it names the missing lookup |
| Commits stop on one stream | It is halted: `GET /api/exceptions` |
| Message stays `DENIED` | Intended. Ask for reassessment, or activate another policy |

Apache-2.0. Counterparties, policies and evaluation cases are synthetic.
