"""Agent skills: versioned SKILL.md files that hold an agent's working method."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

import yaml


@dataclass(frozen=True)
class Skill:
    name: str
    description: str
    body: str


def load_skills(directory: Path) -> list[Skill]:
    skills = []
    for file in sorted(directory.glob("*/SKILL.md")):
        _, header, body = file.read_text().split("---", 2)
        meta = yaml.safe_load(header)
        if meta["name"] != file.parent.name:
            raise ValueError(f"{file}: name must match its directory")
        skills.append(Skill(meta["name"], meta["description"], body.strip()))
    return skills


def fingerprint(*texts: str) -> str:
    """Goes into every event as part of promptVersion, so an edited prompt or skill is visible in the data."""
    return hashlib.sha256("\x1f".join(texts).encode()).hexdigest()[:10]
