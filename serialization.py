"""
Utilities for message serialization and deserialization.
"""

import json
from typing import Any


def serialize_payload(payload: dict[str, Any]) -> str:
    """
    Serialize message payload to JSON string.

    Args:
        payload: Dictionary to serialize

    Returns:
        JSON string representation

    Raises:
        TypeError: If payload contains non-serializable types
        ValueError: If payload is invalid
    """
    if not isinstance(payload, dict):
        raise TypeError(f"Payload must be a dict, got {type(payload).__name__}")

    try:
        return json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
    except (TypeError, ValueError) as e:
        raise TypeError(f"Payload is not JSON-serializable: {e}") from e


def deserialize_payload(data: str | dict[str, Any]) -> dict[str, Any]:
    """
    Deserialize message payload from JSON.

    Args:
        data: JSON string or dict (from JSONB column)

    Returns:
        Deserialized dictionary

    Raises:
        ValueError: If data is invalid JSON
    """
    if isinstance(data, dict):
        return data

    if isinstance(data, str):
        try:
            result = json.loads(data)
            if not isinstance(result, dict):
                raise ValueError("Payload must deserialize to a dict")
            return result
        except json.JSONDecodeError as e:
            raise ValueError(f"Invalid JSON payload: {e}") from e

    raise TypeError(f"Expected str or dict, got {type(data).__name__}")
