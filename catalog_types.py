"""Checked JSON object boundary for small, locally persisted catalog records."""

import json
from collections.abc import Mapping


def json_object(raw: str | bytes) -> dict[str, object]:
    value: object = json.loads(raw)
    return object_fields(value)


def object_fields(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise TypeError("catalog record must be a JSON object")
    fields: dict[str, object] = {}
    for key, field in value.items():
        if not isinstance(key, str):
            raise TypeError("catalog record names must be strings")
        fields[key] = field
    return fields


def text_field(record: Mapping[str, object], key: str) -> str:
    value = record[key]
    if not isinstance(value, str):
        raise TypeError(f"{key} must be text")
    return value
