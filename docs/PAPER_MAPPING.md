# From the paper to the code

| Paper | Code |
|---|---|
| §3 architecture, Fig. 1, Table 1 roles | `compose.yaml`, `agents/`, `services/` |
| §3 effect authority separated from agents | `deploy/db/V2__least_privilege.sql` |
| §4 `h = H(s, n, k, p)` | `Canonical.digest`, `integrity.source_digest` |
| §4 authenticated source manifest | `SourceEntry.intact`, `IntakeService` |
| §4 `V(q_a, P)` | `ReviewBinding.violation`, `Actors.authentic` |
| §4 epoch check inside the effect transaction | `OwnershipStore.lockForCommit`, `CommitService.decide` |
| §4 interval completion condition | `Reconciler.compare` |
| §4 time-indexed epoch and policy | `epoch_history`, `policy_history`, `RecoveryService.effects` |
| §5 checkpoint is only a hint | `stream_checkpoint` is written and never read by recovery |
| §5 repair with chained evidence | `repair_request`, `causationId` on `message.accepted` |
| §5 reassessment only under authority | `CommitService.earlierDenials`, `reassessment` |
| §5 halt on conflict, human review | `RecoveryService.open`, `resolve` |
| §6 reference model, Table 2 | `evaluation/reference_model.py` |
| §7.1 recorded and live modes | `DECISION_MODE`, `recording.py` |
| §7.1 inbox/outbox | `proposal_inbox`, `review_inbox`, `*_outbox` |
| §7.2 fault injection | `evaluation/live.py`, `scripts/ablation.sh` |
| §7.3 independent oracle, latency | `evaluation/oracle.py`, `evaluation/load.py` |

## Why live runs differ from Table 2

The reference model and the running system treat a **rejected** proposal differently. In the model a rejected proposal is
submitted again cleanly in every variant, so D, F or A alone can complete a case. In the running system resubmission is
the reconciler's job. With R off, a rejected message stays missing. The effect is that live `1110` has many more missing
cases than the model's `1110`, although it commits nothing wrong.

Other differences to state in the paper:

- Live fault cases use epoch and policy revision 1. The model uses 2 and 4.
- `genuine_denial` is a real denial in the live runs and must remain unresolved. The model's `denied_review` is an injected
  wrong denial that a clean retry corrects.
- The conflicting effect in live runs has no valid evidence, so it counts as both wrong and unbound. In the model its
  evidence is valid and it counts as wrong only.
- `seconds` in the live results depends mostly on `GRACE` and the scan interval. Report those settings with it.

## Points to check against your manuscript

- The case definitions were rebuilt from §6. All seven published rows of Table 2 match, but the original traces were not
  available, so compare the case-level rows (`reference_traces.csv`) with yours.
- §6 says there is no broker, authentication, concurrency or durable database. That stays true of the pilot. Describe this
  system separately.
- §8 asks for an independent oracle. The one here shares no code with the services, but the same project wrote both.
  A second person should review it.
- One actor per role is pinned. Credential revocation works by removing the actor and restarting the services; effects that
  relied on it will then be reported as `UNBOUND_APPROVAL`. Time-indexed keys are not implemented.
- PostgreSQL is a single authority for journal, ownership and ledger. The design assumes it is available and does not
  implement consensus.
