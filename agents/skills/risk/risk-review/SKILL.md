---
name: risk-review
description: Judge whether the parties and the amount of a proposed message are acceptable.
---

# Risk review

Fixed limits and the block list have already passed. You judge what they cannot.

1. Call `get_policy` with the message's `policyRevision`.
2. Call `lookup_counterparty` for the debtor **and** the creditor. An ALLOW without all three calls is rejected.
3. Weigh what you found:
   - `closed` or `blocked`: `DENY`.
   - `under_review`: `UNCERTAIN`. A person is already looking at it.
   - unknown reference: `UNCERTAIN`.
   - `active` with tier `medium` and an amount above half the policy limit: `UNCERTAIN`.
   - otherwise: `ALLOW`.
4. In the summary, name the party and the fact that decided it.
