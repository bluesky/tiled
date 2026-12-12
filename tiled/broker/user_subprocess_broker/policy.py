"""Choosing which uid a brokered operation should run as.

This is policy for the *subprocess* broker: it is meaningless to an in-process
or socket-based implementation. The generic package only knows that an opaque
value -- the request's session scope -- may be attached to a request;
interpreting it as an OS identity is this implementation's concern.

The request integration populates the ContextVar from authenticated session
state. When the scope carries no explicit OS identity mapping,
:class:`UserSubprocessBroker` rejects the operation.
"""

from __future__ import annotations

import dataclasses
import re
from typing import Any


@dataclasses.dataclass(frozen=True)
class TargetCredentials:
    """The OS identity a brokered operation should run as.

    Either field may be absent. ``username`` is preferred when present, because
    ``sudo -u <name>`` resolves it itself and avoids duplicating ``/etc/passwd``
    lookups inside Tiled; otherwise ``uid`` is used (``sudo -u#<uid>``).
    """

    uid: int | None = None
    username: str | None = None

    @classmethod
    def from_uid(cls, uid: int) -> TargetCredentials:
        return cls(uid=int(uid))

    @classmethod
    def from_username(cls, username: str) -> TargetCredentials:
        return cls(username=username)


def _as_uid(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    if isinstance(value, str) and value.isdigit():
        return int(value)
    return None


def _as_username(value: Any) -> str | None:
    "A safe local account name, rejecting flags and arbitrary user claims."
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*\$?", value):
        return value
    return None


def _lookup(source: Any, key: str) -> Any:
    "Read ``key`` from a mapping or an attribute holder, whichever applies."
    if isinstance(source, dict):
        return source.get(key)
    return getattr(source, key, None)


def credentials_from_session_scope(scope: Any) -> TargetCredentials | None:
    """Interpret only an explicitly mapped OS identity from authenticated state.

    An authenticator must deliberately provide ``os_uid`` or ``os_username``;
    generic application fields such as ``username`` or ``sub`` are not OS
    identity mappings. Missing or invalid mappings return ``None`` so the
    broker can fail closed.
    """
    if scope is None:
        return None
    for key in ("os_uid",):
        uid = _as_uid(_lookup(scope, key))
        if uid is not None:
            return TargetCredentials.from_uid(uid)
    for key in ("os_username",):
        username = _as_username(_lookup(scope, key))
        if username is not None:
            return TargetCredentials.from_username(username)
    return None
