"""
Tests for message serialization.
"""

import json
from typing import Any

import pytest

from postgres_messaging.serialization import deserialize_payload, serialize_payload


class TestSerializePayload:
    """Tests for serialize_payload function."""

    def test_serialize_simple_dict(self):
        """Test serializing a simple dictionary."""
        payload = {"key": "value", "number": 42}
        result = serialize_payload(payload)

        assert isinstance(result, str)
        assert json.loads(result) == payload

    def test_serialize_nested_dict(self):
        """Test serializing nested dictionary."""
        payload = {
            "user": {"id": 123, "name": "John"},
            "items": [1, 2, 3],
            "metadata": {"count": 5},
        }
        result = serialize_payload(payload)

        assert isinstance(result, str)
        assert json.loads(result) == payload

    def test_serialize_with_unicode(self):
        """Test serializing dictionary with unicode characters."""
        payload = {"message": "Hello 世界", "emoji": "🚀"}
        result = serialize_payload(payload)

        assert isinstance(result, str)
        assert json.loads(result) == payload
        assert "世界" in result
        assert "🚀" in result

    def test_serialize_empty_dict(self):
        """Test serializing empty dictionary."""
        payload: dict[str, Any] = {}
        result = serialize_payload(payload)

        assert result == "{}"

    def test_serialize_with_none_values(self):
        """Test serializing dictionary with None values."""
        payload = {"key": None, "other": "value"}
        result = serialize_payload(payload)

        deserialized = json.loads(result)
        assert deserialized["key"] is None
        assert deserialized["other"] == "value"

    def test_serialize_non_dict_raises_error(self):
        """Test that non-dict input raises TypeError."""
        with pytest.raises(TypeError, match="Payload must be a dict"):
            serialize_payload("not a dict")  # type: ignore[arg-type]

        with pytest.raises(TypeError, match="Payload must be a dict"):
            serialize_payload([1, 2, 3])  # type: ignore[arg-type]

        with pytest.raises(TypeError, match="Payload must be a dict"):
            serialize_payload(42)  # type: ignore[arg-type]

    def test_serialize_non_serializable_raises_error(self):
        """Test that non-JSON-serializable content raises TypeError."""
        payload = {"function": lambda x: x}

        with pytest.raises(TypeError, match="not JSON-serializable"):
            serialize_payload(payload)

    def test_serialize_with_datetime_raises_error(self):
        """Test that datetime objects raise error."""
        from datetime import datetime

        payload = {"timestamp": datetime.now()}

        with pytest.raises(TypeError, match="not JSON-serializable"):
            serialize_payload(payload)


class TestDeserializePayload:
    """Tests for deserialize_payload function."""

    def test_deserialize_json_string(self):
        """Test deserializing valid JSON string."""
        json_str = '{"key": "value", "number": 42}'
        result = deserialize_payload(json_str)

        assert isinstance(result, dict)
        assert result == {"key": "value", "number": 42}

    def test_deserialize_dict_passthrough(self):
        """Test that dict input is passed through."""
        payload = {"key": "value"}
        result = deserialize_payload(payload)

        assert result is payload

    def test_deserialize_nested_structure(self):
        """Test deserializing nested structure."""
        json_str = '{"user": {"id": 123}, "items": [1, 2, 3]}'
        result = deserialize_payload(json_str)

        assert result["user"]["id"] == 123
        assert result["items"] == [1, 2, 3]

    def test_deserialize_empty_dict(self):
        """Test deserializing empty dict."""
        result = deserialize_payload("{}")
        assert result == {}

    def test_deserialize_invalid_json_raises_error(self):
        """Test that invalid JSON raises ValueError."""
        with pytest.raises(ValueError, match="Invalid JSON"):
            deserialize_payload("{invalid json}")

        with pytest.raises(ValueError, match="Invalid JSON"):
            deserialize_payload("not json at all")

    def test_deserialize_non_dict_json_raises_error(self):
        """Test that JSON array raises ValueError."""
        with pytest.raises(ValueError, match="must deserialize to a dict"):
            deserialize_payload("[1, 2, 3]")

        with pytest.raises(ValueError, match="must deserialize to a dict"):
            deserialize_payload('"string"')

        with pytest.raises(ValueError, match="must deserialize to a dict"):
            deserialize_payload("42")

    def test_deserialize_invalid_type_raises_error(self):
        """Test that invalid input type raises TypeError."""
        with pytest.raises(TypeError, match="Expected str or dict"):
            deserialize_payload(42)  # type: ignore[arg-type]

        with pytest.raises(TypeError, match="Expected str or dict"):
            deserialize_payload([1, 2, 3])  # type: ignore[arg-type]

    def test_roundtrip_serialization(self):
        """Test that serialize -> deserialize preserves data."""
        original = {
            "user": "john",
            "age": 30,
            "active": True,
            "balance": 99.99,
            "tags": ["a", "b", "c"],
            "metadata": {"count": 5},
        }

        serialized = serialize_payload(original)
        deserialized = deserialize_payload(serialized)

        assert deserialized == original
