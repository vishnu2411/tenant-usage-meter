"""API key generation, hashing and a small per-process cache of resolved keys."""

import hashlib
import secrets
import time
from dataclasses import dataclass

KEY_PREFIX = "tum_"


def generate_api_key() -> str:
    """A new random key: prefix + 256 bits from the OS CSPRNG, URL-safe."""
    return KEY_PREFIX + secrets.token_urlsafe(32)


def hash_api_key(key: str) -> bytes:
    """SHA-256 of the key. Keys are high-entropy random strings, so a fast hash
    is safe (no dictionary to attack) and keeps lookups cheap."""
    return hashlib.sha256(key.encode()).digest()


@dataclass(frozen=True, slots=True)
class Tenant:
    id: int


class KeyCache:
    """Maps key hash -> tenant (or None for an unknown key) with a TTL.

    Avoids a database round trip on every request. Unknown keys are cached
    briefly too, so a client hammering with a bad key can't hammer Postgres.
    Bounded: when full, it is simply cleared; a refill costs one query per key.
    """

    def __init__(self, ttl_s: float, negative_ttl_s: float = 5.0, max_size: int = 100_000):
        self._ttl = ttl_s
        self._negative_ttl = negative_ttl_s
        self._max_size = max_size
        self._entries: dict[bytes, tuple[float, Tenant | None]] = {}

    def get(self, key_hash: bytes) -> tuple[bool, Tenant | None]:
        entry = self._entries.get(key_hash)
        if entry is None or entry[0] < time.monotonic():
            return False, None
        return True, entry[1]

    def put(self, key_hash: bytes, tenant: Tenant | None) -> None:
        if len(self._entries) >= self._max_size:
            self._entries.clear()
        ttl = self._ttl if tenant is not None else self._negative_ttl
        self._entries[key_hash] = (time.monotonic() + ttl, tenant)
