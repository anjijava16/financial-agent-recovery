#!/usr/bin/env python3
"""Create one Ed25519 key per identity for local use.

Writes secrets/keys.env (private seeds and the intake public key) and secrets/actors.yml (public keys that the
gateway and reconciliation service pin). Production keys belong in a secret manager or HSM.
"""

import base64
import os
import sys
from pathlib import Path

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

ACTORS = {"planner-agent": "PLANNER", "validation-agent": "VALIDATION", "risk-agent": "RISK"}
target = Path(__file__).parents[1] / "secrets"


def encode(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def main() -> None:
    if (target / "keys.env").exists():
        sys.exit("secrets/keys.env exists. Remove it only if old evidence no longer has to verify.")
    target.mkdir(mode=0o700, exist_ok=True)
    env, actors = [], ["app:", "  actors:"]
    for name, role in {"intake": None, **ACTORS}.items():
        key = Ed25519PrivateKey.generate()
        private, public = encode(key.private_bytes_raw()), encode(key.public_key().public_bytes_raw())
        variable = name.replace("-agent", "").upper()
        env.append(f"{variable}_PRIVATE_KEY={private}")
        if role:
            actors.append(f'    {name}: "{role}:{public}"')
        else:
            env.append(f"INTAKE_PUBLIC_KEY={public}")
    descriptor = os.open(target / "keys.env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as f:
        f.write("\n".join(env) + "\n")
    (target / "actors.yml").write_text("\n".join(actors) + "\n")
    print("Wrote secrets/keys.env and secrets/actors.yml")


if __name__ == "__main__":
    main()
