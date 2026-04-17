"""Unit tests for node ID and checksum generation."""

import hashlib
import pytest

from aag.utils.checksum import value_checksum, value_node_id


class TestValueNodeId:
    def test_deterministic(self):
        assert value_node_id("email", "x@y.com") == value_node_id("email", "x@y.com")

    def test_type_namespace_prevents_collision(self):
        """SHA-256("email:Munich") != SHA-256("city:Munich")."""
        assert value_node_id("email", "Munich") != value_node_id("city", "Munich")

    def test_matches_manual_sha256(self):
        expected = hashlib.sha256("email:x@y.com".encode()).hexdigest()
        assert value_node_id("email", "x@y.com") == expected

    def test_returns_hex_string(self):
        result = value_node_id("phone", "+49123")
        assert isinstance(result, str)
        assert len(result) == 64
        int(result, 16)  # raises ValueError if not valid hex


class TestValueChecksum:
    def test_deterministic(self):
        assert value_checksum("Munich") == value_checksum("Munich")

    def test_different_values_differ(self):
        assert value_checksum("Berlin") != value_checksum("Munich")

    def test_matches_manual_sha256(self):
        expected = hashlib.sha256("Munich".encode()).hexdigest()
        assert value_checksum("Munich") == expected
