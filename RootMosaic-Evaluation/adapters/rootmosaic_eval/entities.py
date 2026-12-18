from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


def lexical_entity_name(value: str) -> str:
    """Normalize syntax without making a semantic service/entity decision."""
    text = str(value or "").strip().lower()
    if "__" in text:
        text = text.split("__", 1)[0]
    if "::" in text:
        text = text.split("::", 1)[0]
    text = text.replace("_", "-")
    text = re.sub(r"[^a-z0-9:.-]+", "-", text)
    text = re.sub(r"-+", "-", text).strip("-")
    for suffix in ("-direct", "-probe", "-api", "-pod", "-container"):
        if text.endswith(suffix):
            text = text[: -len(suffix)].rstrip("-")
            break
    return text


@dataclass(frozen=True)
class EntityResolution:
    raw: str
    normalized: str
    entity_id: str
    known: bool


class EntityRegistry:
    """Dataset-scoped registry for services, databases, hosts, and aliases."""

    def __init__(self, payload: dict):
        self.payload = payload
        self.dataset = str(payload.get("dataset") or "")
        self.entities = list(payload.get("entities") or [])
        self.entity_ids = {str(item["entity_id"]) for item in self.entities}
        self.entity_types = {
            str(item["entity_id"]): str(item.get("entity_type") or "unknown")
            for item in self.entities
        }
        aliases: dict[str, str] = {}
        for item in self.entities:
            entity_id = str(item["entity_id"])
            for alias in [entity_id, *(item.get("aliases") or [])]:
                normalized = lexical_entity_name(str(alias))
                previous = aliases.get(normalized)
                if previous and previous != entity_id:
                    raise ValueError(f"Alias {alias!r} maps to both {previous!r} and {entity_id!r}")
                aliases[normalized] = entity_id
        self.aliases = aliases

    @classmethod
    def load(cls, path: Path) -> "EntityRegistry":
        return cls(json.loads(path.read_text(encoding="utf-8")))

    def resolve(self, value: str) -> EntityResolution:
        raw = str(value or "")
        normalized = lexical_entity_name(raw)
        entity_id = self.aliases.get(normalized, "")
        if entity_id:
            return EntityResolution(raw, normalized, entity_id, True)

        # Accept Kubernetes pod instance suffixes only when the prefix is a
        # registered entity. Longest-first prevents short-prefix ambiguity.
        for candidate in sorted(self.entity_ids, key=len, reverse=True):
            if not normalized.startswith(candidate + "-"):
                continue
            suffix = normalized[len(candidate) + 1 :]
            if re.fullmatch(r"(?:[a-f0-9]{8,10}-)?[a-z0-9]{5}", suffix):
                return EntityResolution(raw, normalized, candidate, True)
        return EntityResolution(raw, normalized, normalized, False)

    def canonicalize(self, values: Iterable[str]) -> tuple[list[str], list[EntityResolution]]:
        entities: list[str] = []
        seen: set[str] = set()
        resolutions: list[EntityResolution] = []
        for value in values:
            resolved = self.resolve(value)
            resolutions.append(resolved)
            if not resolved.entity_id or resolved.entity_id in seen:
                continue
            seen.add(resolved.entity_id)
            entities.append(resolved.entity_id)
        return entities, resolutions

