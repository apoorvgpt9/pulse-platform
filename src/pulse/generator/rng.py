"""Deterministic randomness and identifiers.

Every random draw is taken from a generator derived from (seed, purpose, entity indices), never from one
shared stream. So the event multiset depends only on the seed and the profile, not on generation order,
sharding or process count (PLAN.md §4.1: "deterministic from a seed and a rate profile").
"""

from __future__ import annotations

import hashlib
import random
import struct

import numpy as np

_PURPOSES: dict[str, int] = {}


def _purpose_id(purpose: str) -> int:
    if purpose not in _PURPOSES:
        _PURPOSES[purpose] = int.from_bytes(hashlib.blake2b(purpose.encode(), digest_size=4).digest(), "big")
    return _PURPOSES[purpose]


def _zigzag(i: int) -> int:
    """Map any integer to a non-negative one bijectively (SeedSequence rejects negatives; warm-up days are < 0)."""
    return 2 * i if i >= 0 else -2 * i - 1


def rng_for(seed: int, purpose: str, *indices: int) -> np.random.Generator:
    """A generator that is a pure function of its arguments."""
    entropy = [_zigzag(seed), _purpose_id(purpose), *(_zigzag(int(i)) for i in indices)]
    return np.random.Generator(np.random.PCG64(np.random.SeedSequence(entropy)))


def prng(seed: int, purpose: str, *indices: object) -> random.Random:
    """A fast scalar generator (Mersenne Twister) that is a pure function of its arguments.

    Used for per-entity scalar draws (about 6x cheaper per draw than numpy's Generator). Only random() is
    guaranteed stable across Python versions; PULSE pins Python 3.12, and determinism is defined as
    "same seed, same profile, same code" (PLAN.md §4.1).
    """
    key = hashlib.blake2b(f"{seed}\x1f{purpose}\x1f{indices!r}".encode(), digest_size=16).digest()
    return random.Random(int.from_bytes(key, "big"))  # noqa: S311 - synthetic data, not cryptography


def stable_id(*parts: object, n: int = 16) -> str:
    """Deterministic hex id from arbitrary parts (no randomness, no clocks)."""
    h = hashlib.blake2b("\x1f".join(map(str, parts)).encode(), digest_size=n)
    return h.hexdigest()


def stable_uuid(*parts: object) -> str:
    """Deterministic UUID-shaped string (version nibble 5-like) for event ids."""
    b = bytearray(hashlib.blake2b("\x1f".join(map(str, parts)).encode(), digest_size=16).digest())
    b[6] = (b[6] & 0x0F) | 0x50
    b[8] = (b[8] & 0x3F) | 0x80
    hx = b.hex()
    return f"{hx[:8]}-{hx[8:12]}-{hx[12:16]}-{hx[16:20]}-{hx[20:]}"


def trace_id(*parts: object) -> str:
    """Deterministic 32-hex W3C trace id (never all zeros)."""
    t = stable_id("trace", *parts, n=16)
    return t if int(t, 16) else "1" + t[1:]


def u64(*parts: object) -> int:
    return int(struct.unpack(">Q", hashlib.blake2b("\x1f".join(map(str, parts)).encode(), digest_size=8).digest())[0])
