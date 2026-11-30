"""Tokenisation of personal data at the producer (ADR 0001, C2 and C12).

Tokens are HMAC-SHA256 values, truncated to 128 bits and hex encoded. Equal inputs give equal tokens, so
joins (ring features) work on tokens alone; nobody without the key can reverse them. Two keys:

- the *member* key tokenises member ids;
- the *contact* key tokenises normalised phone numbers and addresses.

Keys come from the active profile (config/profiles/*.yaml); the local profile uses obviously-local values.
"""

from __future__ import annotations

import hashlib
import hmac
import re
from dataclasses import dataclass

_DIGITS = re.compile(r"\D+")
_SPACES = re.compile(r"\s+")


def normalise_phone(phone: str) -> str:
    digits = _DIGITS.sub("", phone)
    return digits[-10:]  # national significant number; country code and punctuation removed


def normalise_address(address: str) -> str:
    return _SPACES.sub(" ", address.strip().lower())


@dataclass(frozen=True)
class Tokeniser:
    member_key: bytes
    contact_key: bytes

    @staticmethod
    def _tok(key: bytes, value: str) -> str:
        return hmac.new(key, value.encode(), hashlib.sha256).hexdigest()[:32]

    def member(self, member_id: str) -> str:
        return self._tok(self.member_key, member_id)

    def phone(self, phone: str) -> str:
        return self._tok(self.contact_key, "p:" + normalise_phone(phone))

    def address(self, address: str) -> str:
        return self._tok(self.contact_key, "a:" + normalise_address(address))


LOCAL_TOKENISER = Tokeniser(
    member_key=b"pulse-local-member-key-not-a-secret", contact_key=b"pulse-local-contact-key-not-a-secret"
)
