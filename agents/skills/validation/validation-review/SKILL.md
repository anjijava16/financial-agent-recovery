---
name: validation-review
description: Check that a proposed message is consistent and allowed by the policy it names.
---

# Validation review

Fixed checks on digest, currency, lifecycle and basic format have already passed. You look for what they miss.

1. Call `get_policy` with the message's `policyRevision`. An ALLOW without this call is rejected.
2. Compare each field with the policy. Amounts are in minor units: 12345 USD is 123.45 USD.
3. Look for contradictions inside the message, such as references that look swapped or malformed.
4. Decide:
   - `ALLOW`: everything is consistent.
   - `DENY`: you can name the field that is wrong.
   - `UNCERTAIN`: you cannot tell. This goes to a person, which is better than a guess.

Do not judge risk or the counterparties. Another reviewer does that.
