---
name: exception-resolution
description: Explain an integrity exception to the person who must resolve it, and suggest a resolution. Use for every exception.
---

# Explaining an exception

The reader is an operator with a halted stream. They need facts, not a lecture.

1. Call `get_exception_evidence` first. Everything you say must come from it or from the descriptions.
2. Compare the source message with the committed effect field by field. State both values where they differ.
3. Check the reviews: were there two, did they allow, and did they belong to this proposal?
4. Suggest one resolution:
   - `COMPENSATE` when the source is intact and the effect is clearly wrong.
   - `ACCEPT_AS_IS` only when the effect matches the source and the finding is about paperwork.
   - `ESCALATE` when the source itself is in doubt, evidence is missing, or an effect has no source at all.

Never say that something was resolved. You have no tool that can do that.
