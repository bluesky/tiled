from abc import ABC, abstractmethod
from collections.abc import Iterable

from ..adapters.protocols import BaseAdapter
from ..server.schemas import Principal
from ..type_aliases import AccessTags, Filters, Scopes

# Prefixes of principal tags ('user:<id>', 'service:<uuid>'), which mark
# nodes as owned by a single principal.
PRINCIPAL_TAG_PREFIXES = ("user:", "service:")

# Version counter for the compiled-tag state in the database. Incremented
# after every compiler run in this process, so that caches of data derived
# from the compiled tags (the policy's granted-tags cache, the catalog
# context's resolved tag-id cache; see caching.CompiledTagsCache) are
# invalidated immediately within this process.
# Changes made by *other* processes are covered by those caches' TTLs
# instead. Tag rows that a write registers (catalog.core.register_tag_rows)
# are not a change in this sense: they grant nothing, and the tag-id cache
# looks for them on every call.
# This lives here (rather than in access_tags) because it is needed by
# modules that cannot import access_tags without a circular import.
_COMPILED_TAGS_VERSION = 0


def compiled_tags_version():
    "Current version of the compiled-tag state; changes when the tags change."
    return _COMPILED_TAGS_VERSION


def mark_compiled_tags_changed():
    "Invalidate caches of compiled-tag state by advancing the version."
    global _COMPILED_TAGS_VERSION
    _COMPILED_TAGS_VERSION += 1


class ApprovedAccessTags(frozenset[str]):
    "Access tags an access policy approved; only these get new rows on write."


def normalize_access_tags(tags: Iterable[str] = ()) -> AccessTags:
    """
    Validate tag names and normalize them to a frozenset.

    A bare string is rejected rather than accepted: frozenset("abc") would
    silently produce {'a', 'b', 'c'} instead of {'abc'}.
    """
    if isinstance(tags, str):
        raise TypeError(
            "access tags must be an iterable of strings, not a single string."
        )
    if isinstance(tags, frozenset):
        return tags  # keeps ApprovedAccessTags
    return frozenset(tags)


class AccessPolicy(ABC):
    @abstractmethod
    async def init_node(
        self,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None = None,
    ) -> tuple[bool, AccessTags]:
        pass

    async def modify_node(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        access_tags: AccessTags | None,
    ) -> tuple[bool, AccessTags]:
        return (False, access_tags or normalize_access_tags())

    @abstractmethod
    async def allowed_scopes(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
    ) -> Scopes:
        pass

    @abstractmethod
    async def filters(
        self,
        node: BaseAdapter,
        principal: Principal,
        authn_access_tags: AccessTags | None,
        authn_scopes: Scopes,
        scopes: Scopes,
    ) -> Filters:
        pass
