"""Digests of JSON documents: SHA-256 over the canonical form of RFC 8785 (guide Section 3.4).

The platform computes the digests of descriptors, parameter blocks and grants this way, so that two parties
holding the same document agree on its digest whatever its key order, spacing or number formatting."""

import hashlib
from typing import Any

import rfc8785


def canonical_digest(document: Any) -> str:
    """The digest of a JSON document, in the form sha256:<64 hexadecimal digits>."""
    return "sha256:" + hashlib.sha256(rfc8785.dumps(document)).hexdigest()
