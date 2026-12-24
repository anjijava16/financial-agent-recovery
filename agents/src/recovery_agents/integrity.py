"""Canonical bytes, source digest and Ed25519 signatures.

Must match the Java implementation byte for byte; contracts/vectors/integrity.json pins both sides.
"""

import base64
import hashlib
import struct

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

PAYLOAD_FIELDS = ("debtorRef", "creditorRef", "amountMinor", "currency", "lifecycle")


def canonical(*fields: object) -> bytes:
    encoded = (str(f).encode() for f in fields)
    return b"".join(struct.pack(">I", len(b)) + b for b in encoded)


def source_digest(event: dict) -> str:
    payload = [event[f] for f in PAYLOAD_FIELDS]
    return hashlib.sha256(
        canonical("source.v1", event["stream"], event["sequence"], event["messageKey"], *payload)
    ).hexdigest()


def proposal_bytes(p: dict) -> bytes:
    names = ("eventId", "taskId", "stream", "sequence", "messageKey", "digest", "policyRevision", "epoch", "actor")
    return canonical("proposal.v1", *(p[n] for n in names))


def review_bytes(q: dict) -> bytes:
    names = (
        "eventId", "taskId", "proposalEventId", "messageKey", "digest", "policyRevision", "role", "actor", "decision",
        "modelId", "decisionMode",
    )  # fmt: skip
    return canonical("review.v1", *(q[n] for n in names))


class Signer:
    def __init__(self, seed_base64: str):
        self._key = Ed25519PrivateKey.from_private_bytes(base64.b64decode(seed_base64, validate=True))

    def sign(self, message: bytes) -> str:
        return base64.b64encode(self._key.sign(message)).decode()

    @property
    def public_key(self) -> str:
        return base64.b64encode(self._key.public_key().public_bytes_raw()).decode()
