from typing import Literal

from pydantic import BaseModel, Field


class ProposalDraft(BaseModel):
    """Why this message should be processed. Content, identity and authority are not the model's to set."""

    rationale: str = Field(min_length=1, max_length=1500)


class ReviewDraft(BaseModel):
    """An independent review of one proposal."""

    decision: Literal["ALLOW", "DENY", "UNCERTAIN"]
    summary: str = Field(min_length=1, max_length=1500, description="Short justification for the record.")


class AdvisoryDraft(BaseModel):
    """Help for the person who resolves an integrity exception."""

    explanation: str = Field(min_length=1, max_length=3000, description="What happened, in plain words.")
    suggestion: Literal["ACCEPT_AS_IS", "COMPENSATE", "ESCALATE"]
