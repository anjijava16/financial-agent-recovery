"""Recorded structured decisions, so a study can replay identical agent output."""

import hashlib
import json
import os
import tempfile
from pathlib import Path


class RecordingMissing(LookupError):
    """No recording exists for this input. The study counts it as indeterminate, never as success."""


class Recorder:
    def __init__(self, directory: Path):
        self._dir = directory

    def _path(self, identity: dict) -> Path:
        canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return self._dir / f"{hashlib.sha256(canonical.encode()).hexdigest()}.json"

    def load(self, identity: dict) -> dict:
        try:
            return json.loads(self._path(identity).read_text())["output"]
        except FileNotFoundError as e:
            raise RecordingMissing(json.dumps(identity)[:300]) from e

    def save(self, identity: dict, output: dict) -> None:
        self._dir.mkdir(parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(dir=self._dir, suffix=".tmp")
        with os.fdopen(fd, "w") as f:
            json.dump({"input": identity, "output": output}, f, indent=2, sort_keys=True)
        os.replace(temp, self._path(identity))
