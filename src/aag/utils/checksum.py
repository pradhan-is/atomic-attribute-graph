"""Deterministic node ID and checksum generation for AAG value nodes."""

import hashlib


def value_node_id(node_type: str, value: str) -> str:
    """
    Deterministic node_id for a value node: SHA-256(node_type + ":" + value).

    Using the type as a namespace prevents collisions between e.g.
    an email and a phone that happen to share the same string.
    """
    raw = f"{node_type}:{value}".encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def value_checksum(value: str) -> str:
    """
    SHA-256 of the raw value string — used as the deduplication key in
    graph.nodes.  Two value nodes with the same (node_type, checksum)
    are identical and should not both be written.
    """
    return hashlib.sha256(value.encode("utf-8")).hexdigest()
