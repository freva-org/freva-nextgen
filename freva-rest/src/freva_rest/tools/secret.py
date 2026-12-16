"""Encrypting the users' gateway tokens before they go into Mongo.

A gateway token (``jg_...``) lets freva-rest start jobs as its user, so
it is kept encrypted with a key that is not in the database: AES-256-GCM
with the deployment's ``API_JOBGATE_TOKEN_KEY`` (32 bytes, base64). The
user's name and the jobgate's URL are the associated data, so a sealed
token copied to another user's record doesn't open.
"""

import base64
import binascii
import os
import secrets

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

VERSION = "v1"


class BadKey(ValueError):
    """The key is missing or not 32 bytes of base64."""


class Unsealable(ValueError):
    """A sealed value doesn't open with this key and context."""


def new_key() -> str:
    """A new random key, base64."""
    return base64.b64encode(secrets.token_bytes(32)).decode()


def load_key(text: str) -> bytes:
    """The key from its base64 text."""
    if not text:
        raise BadKey("no key: set API_JOBGATE_TOKEN_KEY")
    try:
        key = base64.b64decode(text, validate=True)
    except (binascii.Error, ValueError):
        raise BadKey("the key is not base64") from None
    if len(key) != 32:
        raise BadKey(f"the key must be 32 bytes, it is {len(key)}")
    return key


def seal(key: bytes, value: str, context: str) -> str:
    """``value`` encrypted, bound to ``context``."""
    nonce = os.urandom(12)
    data = AESGCM(key).encrypt(nonce, value.encode(), context.encode())
    return f"{VERSION}:{base64.b64encode(nonce + data).decode()}"


def unseal(key: bytes, sealed: str, context: str) -> str:
    """The value :func:`seal` encrypted with the same key and context."""
    version, _, text = sealed.partition(":")
    if version != VERSION:
        raise Unsealable(f"unknown format {version!r}")
    try:
        raw = base64.b64decode(text, validate=True)
        return AESGCM(key).decrypt(raw[:12], raw[12:], context.encode()).decode()
    except (binascii.Error, ValueError, InvalidTag):
        raise Unsealable("wrong key or context") from None
