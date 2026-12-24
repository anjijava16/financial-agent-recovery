# Operations

## What happens when something fails

| Failure | Behaviour |
|---|---|
| Agent crashes mid-event | Its Kafka transaction aborts and the event is processed again. The event ID stays the same |
| Agent stays down | Messages stay missing; repairs are re-sent every `REPAIR_INTERVAL`, up to `MAX_ATTEMPTS`, then `REPAIR_EXHAUSTED` |
| Gateway crashes | Another instance takes over after `LEASE` and raises the epoch. Older proposals are fenced and repaired |
| Gateway pauses and wakes up | Its commits fail the ownership check inside the transaction |
| Database is down | Consumers wait and retry without limit. Nothing is dead-lettered |
| Kafka is down | Intake still accepts messages; the outbox drains when Kafka returns |
| Wrong effect in the ledger | The stream halts until a person resolves the exception |

## Timing

`GRACE` must exceed a normal round trip through all agents. If it is too short, healthy messages are repaired while still in
progress. That is safe but wasteful, and with live models it costs money. Start from the p99 commit latency reported by
`evaluation.load`.

## Before production

- Three or more brokers, replication 3; managed or replicated PostgreSQL.
- TLS and authentication on every connection. The compose file has none.
- One Kafka principal per service and agent, with write access only to its own topic. Signatures already protect reviews, but
  ACLs keep forged events from reaching the inbox at all.
- Signing keys in a secret manager or HSM. `scripts/generate_keys.py` is for local use.
- User authentication in front of the operator API. `person` is recorded as supplied; the shared key does not prove it.
- Phoenix traces contain message content. Decide on masking and retention first.
- `ALLOW_REDUCED_CONTROLS` must stay `false`. With it off, services refuse to start with any control missing.

## Alerts

```sql
SELECT stream FROM stream_ownership WHERE halted;
SELECT kind, count(*), min(opened_at) FROM recovery_exception WHERE status = 'OPEN' GROUP BY kind;
SELECT reason, count(*) FROM evidence_rejection WHERE rejected_at > now() - interval '1 hour' GROUP BY reason;
SELECT count(*), min(created_at) FROM gateway_outbox WHERE sent_at IS NULL;
```

Also watch every `.dlq` topic. `UNAUTHENTICATED_REVIEW` in the third query deserves immediate attention.
