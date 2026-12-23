"""Short-lived caching of data derived from the compiled access tags."""

import time
from collections.abc import Awaitable, Callable, Hashable
from typing import Generic, TypeVar

V = TypeVar("V")

# Version counter for the compiled-tag state in the database. Incremented
# after every compiler run in this process, so that the caches of data derived
# from the compiled tags (see CompiledTagsCache) are invalidated immediately
# within this process. Changes made by *other* processes are covered by the
# TTLs of those caches instead. Tag rows that a write registers
# (catalog.core.register_tag_rows) are not a change in this sense: they grant
# nothing, and the tag-id cache looks for them on every call.
_COMPILED_TAGS_VERSION = 0


def compiled_tags_version() -> int:
    "Current version of the compiled-tag state; changes when the tags change."
    return _COMPILED_TAGS_VERSION


def mark_compiled_tags_changed() -> None:
    "Invalidate caches of compiled-tag state by advancing the version."
    global _COMPILED_TAGS_VERSION
    _COMPILED_TAGS_VERSION += 1


class CompiledTagsCache(Generic[V]):
    """
    A bounded cache of values derived from the compiled access tags.

    An entry lives for `ttl` seconds from the moment it is stored. Reading an
    entry does not extend its life, so a value is never served for longer
    than `ttl`. All entries are dropped at once when compiled_tags_version()
    advances, that is, when this process changes the compiled tags. A change
    made by another process is seen when the entries expire.

    Expired entries are released the next time the cache is used. When the
    cache is full, the entry closest to expiry makes room for a new one.

    A `ttl` of 0 disables the cache: nothing is stored.

    A key can be large (a frozenset of thousands of tag names), and comparing
    it with the stored key is then most of the cost of a hit. This is why a
    hit takes exactly one dictionary lookup.

    This is not thread-safe. Use it from the event loop only.
    """

    def __init__(
        self,
        maxsize: int,
        ttl: float,
        timer: Callable[[], float] = time.monotonic,
    ) -> None:
        if not ttl >= 0:  # written this way to reject NaN as well
            raise ValueError(
                f"The cache TTL must be a non-negative number of seconds, not {ttl!r}."
            )
        if maxsize < 1:
            raise ValueError(
                f"The cache must hold at least one entry, not {maxsize!r}."
            )
        self._maxsize = maxsize
        self._ttl = ttl
        self._timer = timer
        # {key: (deadline, value)}. A dict keeps the order of insertion, which
        # is also the order of expiry, because every entry lives equally long.
        self._entries: dict[Hashable, tuple[float, V]] = {}
        self._version = compiled_tags_version()

    def _drop_outdated_entries(self) -> float:
        "Drop the entries that must no longer be served. Return the current time."
        version = compiled_tags_version()
        if version != self._version:
            self._entries.clear()
            self._version = version
        now = self._timer()
        expired = []
        for key, (deadline, _) in self._entries.items():
            if deadline > now:
                break  # the entries after this one expire later still
            expired.append(key)
        for key in expired:
            del self._entries[key]
        return now

    def get(self, key: Hashable) -> V | None:
        "Return the value stored under `key`, or None if there is none."
        if not self._ttl:
            return None
        self._drop_outdated_entries()
        entry = self._entries.get(key)
        return None if entry is None else entry[1]

    def put(self, key: Hashable, value: V, version: int) -> None:
        """
        Store `value`, which was derived while the compiled tags were at `version`.

        Read `version` from compiled_tags_version() before the first query
        that the value is derived from. If the compiled tags have changed
        since, the value may be out of date and is not stored.
        """
        if not self._ttl:
            return
        now = self._drop_outdated_entries()
        if version != self._version:
            return
        # Remove any previous entry first, so that the new one goes last.
        self._entries.pop(key, None)
        while len(self._entries) >= self._maxsize:
            del self._entries[next(iter(self._entries))]
        self._entries[key] = (now + self._ttl, value)

    async def get_or_derive(
        self, key: Hashable, derive: Callable[[], Awaitable[V]]
    ) -> V:
        """
        Return the value stored under `key`. If there is none, await `derive()`,
        which queries the compiled tags, then store and return its result.
        """
        value = self.get(key)
        if value is None:
            # Read the version before querying, so that a value derived from
            # tags that change in the meantime is not stored.
            version = compiled_tags_version()
            value = await derive()
            self.put(key, value, version)
        return value

    def __len__(self) -> int:
        self._drop_outdated_entries()
        return len(self._entries)
