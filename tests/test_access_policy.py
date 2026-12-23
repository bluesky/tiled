import collections
import uuid
import weakref
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import respx
from httpx2 import Response
from pydantic import HttpUrl, SecretStr

from tiled.access_control.access_policies import (
    ALL_ACCESS,
    ExternalPolicyDecisionPoint,
    TagBasedAccessPolicy,
)
from tiled.access_control.caching import (
    CompiledTagsCache,
    compiled_tags_version,
    mark_compiled_tags_changed,
)
from tiled.access_control.protocols import normalize_access_tags
from tiled.access_control.scopes import NO_SCOPES
from tiled.queries import AccessTagsFilter
from tiled.server.schemas import Principal, PrincipalType
from tiled.type_aliases import AccessTags, Scopes


@pytest.fixture
def external_policy() -> ExternalPolicyDecisionPoint:
    class TestExternalPolicyDecisionPoint(ExternalPolicyDecisionPoint):
        def build_input(
            self,
            principal: Principal,
            authn_access_tags: AccessTags | None,
            authn_scopes: Scopes,
            access_tags: AccessTags | None = None,
        ) -> str:
            return ""

    return TestExternalPolicyDecisionPoint(
        authorization_provider=HttpUrl("http://example.com"),
        create_node_endpoint="allow",
        allowed_tags_endpoint="tags",
        scopes_endpoint="scopes",
    )


@pytest.fixture
def principal() -> Principal:
    return Principal(
        type=PrincipalType.user,
        identities=[{"id": "alice", "provider": "dummy"}],
        uuid=uuid.uuid4(),
        access_token=SecretStr("token123"),
    )


@pytest.mark.asyncio
@respx.mock
async def test_node_access_allowed(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._create_node).mock(
        return_value=Response(200, json={"result": True})
    )
    assert await external_policy.init_node(
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
        access_tags=normalize_access_tags(["beamline_x_user"]),
    ) == (True, normalize_access_tags(["beamline_x_user"]))


@pytest.mark.asyncio
@respx.mock
async def test_node_access_denied(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._create_node).mock(
        return_value=Response(200, json={"result": False})
    )
    with pytest.raises(ValueError):
        await external_policy.init_node(
            principal=principal,
            authn_access_tags=normalize_access_tags(),
            authn_scopes=set([]),
            access_tags=normalize_access_tags(["beamline_x_user"]),
        )


@pytest.mark.asyncio
@respx.mock
async def test_node_modify_allowed(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    node = MagicMock()
    node.access_tags = None
    respx.post(external_policy._create_node).mock(
        return_value=Response(200, json={"result": True})
    )
    assert await external_policy.modify_node(
        node=node,
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
        access_tags=normalize_access_tags(["beamline_x_user"]),
    ) == (True, normalize_access_tags(["beamline_x_user"]))


@pytest.mark.asyncio
@respx.mock
async def test_node_modify_denied(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    node = MagicMock()
    node.access_tags = None
    respx.post(external_policy._create_node).mock(
        return_value=Response(200, json={"result": False})
    )
    with pytest.raises(ValueError):
        await external_policy.modify_node(
            node=node,
            principal=principal,
            authn_access_tags=normalize_access_tags(),
            authn_scopes=set([]),
            access_tags=normalize_access_tags(["beamline_x_user"]),
        )


@pytest.mark.asyncio
@respx.mock
async def test_node_modify_denied_when_none_returned(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    node = MagicMock()
    node.access_tags = None
    respx.post(external_policy._create_node).mock(return_value=Response(200))
    with pytest.raises(ValueError):
        await external_policy.modify_node(
            node=node,
            principal=principal,
            authn_access_tags=normalize_access_tags(),
            authn_scopes=set([]),
            access_tags=normalize_access_tags(["beamline_x_user"]),
        )


@pytest.mark.asyncio
async def test_node_modify_with_same_not_modified(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    node = MagicMock()
    node.access_tags = normalize_access_tags(["beamline_x_user"])
    assert await external_policy.modify_node(
        node=node,
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
        access_tags=normalize_access_tags(["beamline_x_user"]),
    ) == (False, normalize_access_tags(["beamline_x_user"]))


@pytest.mark.asyncio
@respx.mock
async def test_access_filters(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    output = {"result": ["beamline_x"]}
    respx.post(external_policy._user_tags).mock(return_value=Response(200, json=output))

    filters = await external_policy.filters(
        node=MagicMock(),
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
        scopes=set([]),
    )
    assert filters == [AccessTagsFilter(tags=["beamline_x"])]


@pytest.mark.asyncio
@respx.mock
async def test_allowed_scopes(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._node_scopes).mock(
        return_value=Response(200, json={"result": ["read:data", "write:data"]})
    )

    allowed_scopes = await external_policy.allowed_scopes(
        node=None,
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
    )
    assert allowed_scopes == {"read:data", "write:data"}


@pytest.mark.asyncio
@respx.mock
async def test_allowed_scopes_return_no_scopes_if_invalid_response(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._node_scopes).mock(return_value=Response(200))

    allowed_scopes = await external_policy.allowed_scopes(
        node=None,
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
    )
    assert allowed_scopes == NO_SCOPES


@pytest.mark.asyncio
@respx.mock
async def test_allowed_scopes_return_no_scopes_if_validation_error(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._node_scopes).mock(return_value=Response(200, json=True))

    allowed_scopes = await external_policy.allowed_scopes(
        node=None,
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
    )
    assert allowed_scopes == NO_SCOPES


@respx.mock
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "allow,remote_allow", [(True, None), (False, None), (None, True)]
)
async def test_empty_access_tags_public(
    external_policy: ExternalPolicyDecisionPoint,
    principal: Principal,
    allow: bool | None,
    remote_allow: bool | None,
):
    external_policy._empty_access_tags_public = allow
    policy = external_policy
    if remote_allow is not None:
        route = respx.post(policy._create_node).mock(
            return_value=Response(200, json={"result": remote_allow})
        )
    else:
        route = None

    assert await policy.init_node(
        principal=principal,
        authn_access_tags=normalize_access_tags(),
        authn_scopes=set([]),
        access_tags=None,
    ) == (allow if allow is not None else remote_allow, normalize_access_tags())

    if route:
        assert route.call_count == 1


@respx.mock
@pytest.mark.asyncio
async def test_empty_access_tags_remote_denied(
    external_policy: ExternalPolicyDecisionPoint, principal: Principal
):
    respx.post(external_policy._create_node).mock(
        return_value=Response(200, json={"result": False})
    )
    with pytest.raises(ValueError):
        await external_policy.init_node(
            principal=principal,
            authn_access_tags=normalize_access_tags(),
            authn_scopes=set([]),
            access_tags=None,
        )


# ---- CompiledTagsCache ----
# The cache behind TagBasedAccessPolicy.filters (granted tags) and the
# catalog's resolve_access_tag_ids (see test_catalog.py).


class FakeTimer:
    "A clock that only moves when told to."

    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def test_compiled_tags_cache_hit_and_miss():
    cache = CompiledTagsCache(maxsize=4, ttl=60)
    assert cache.get("a") is None
    cache.put("a", ("value",), compiled_tags_version())
    assert cache.get("a") == ("value",)
    assert cache.get("b") is None
    assert len(cache) == 1


def test_compiled_tags_cache_keeps_falsy_values():
    "An empty tag set is a valid cached value, distinct from a miss."
    cache = CompiledTagsCache(maxsize=4, ttl=60)
    cache.put("a", frozenset(), compiled_tags_version())
    assert cache.get("a") == frozenset()
    assert cache.get("a") is not None


def test_compiled_tags_cache_expires_on_a_fixed_window():
    timer = FakeTimer()
    cache = CompiledTagsCache(maxsize=4, ttl=60, timer=timer)
    cache.put("a", 1, compiled_tags_version())
    timer.now += 59
    assert cache.get("a") == 1
    timer.now += 1  # 60 s after it was stored: the hit above did not extend it
    assert cache.get("a") is None


def test_compiled_tags_cache_releases_expired_entries():
    "Expired entries are dropped when the cache is used, not only when it is full."

    class Value:
        pass

    timer = FakeTimer()
    cache = CompiledTagsCache(maxsize=100, ttl=60, timer=timer)
    value = Value()
    still_held = weakref.ref(value)
    cache.put("a", value, compiled_tags_version())
    del value
    timer.now += 61
    assert still_held() is not None  # expired, but nothing has used the cache
    assert cache.get("another key") is None
    assert still_held() is None


def test_compiled_tags_cache_stores_a_key_again_with_a_new_lifetime():
    timer = FakeTimer()
    cache = CompiledTagsCache(maxsize=4, ttl=60, timer=timer)
    cache.put("a", "first", compiled_tags_version())
    timer.now += 10
    cache.put("b", "other", compiled_tags_version())
    timer.now += 20
    cache.put("a", "second", compiled_tags_version())  # 30 s after the first
    assert len(cache) == 2
    timer.now += 41  # 71 s after "a" was first stored, 61 s after "b" was
    assert cache.get("a") == "second"
    assert cache.get("b") is None
    timer.now += 20  # 61 s after "a" was stored again
    assert cache.get("a") is None


@pytest.mark.parametrize("ttl", [0, 0.0])
def test_compiled_tags_cache_disabled_with_zero_ttl(ttl):
    cache = CompiledTagsCache(maxsize=4, ttl=ttl)
    cache.put("a", 1, compiled_tags_version())
    assert not cache._entries  # nothing is held, not even until the next use
    assert cache.get("a") is None
    assert len(cache) == 0


@pytest.mark.parametrize("ttl", [-1, float("nan")])
def test_compiled_tags_cache_rejects_invalid_ttl(ttl):
    with pytest.raises(ValueError, match="non-negative"):
        CompiledTagsCache(maxsize=4, ttl=ttl)


def test_compiled_tags_cache_rejects_invalid_maxsize():
    with pytest.raises(ValueError, match="at least one"):
        CompiledTagsCache(maxsize=0, ttl=60)


def test_compiled_tags_cache_is_bounded():
    cache = CompiledTagsCache(maxsize=4, ttl=60)
    for key in range(10):
        cache.put(key, key, compiled_tags_version())
    assert len(cache) == 4
    assert cache.get(9) == 9  # the most recent entries are the ones kept
    assert cache.get(0) is None


def test_compiled_tags_cache_dropped_when_tags_change():
    cache = CompiledTagsCache(maxsize=4, ttl=60)
    cache.put("a", 1, compiled_tags_version())
    mark_compiled_tags_changed()
    assert cache.get("a") is None
    assert len(cache) == 0


def test_compiled_tags_cache_does_not_store_outdated_values():
    "A value derived before the tags changed must not be served afterwards."
    cache = CompiledTagsCache(maxsize=4, ttl=60)
    version = compiled_tags_version()  # read before "querying"
    mark_compiled_tags_changed()  # the tags change while the query runs
    cache.put("a", "derived from the old tags", version)
    assert cache.get("a") is None
    # A value derived after the change is stored as usual.
    cache.put("a", "derived from the new tags", compiled_tags_version())
    assert cache.get("a") == "derived from the new tags"


def test_compiled_tags_version_monotonic():
    v0 = compiled_tags_version()
    mark_compiled_tags_changed()
    assert compiled_tags_version() == v0 + 1


# ---- Granted-tags cache (TagBasedAccessPolicy.filters) ----
# The cache holds the set of tags granted to a principal for the requested
# scopes, derived from the compiled grant tables. See also the catalog-side
# tests for the resolved tag-id cache in test_catalog.py.

GRANTED_TAGS_PARSER = "tiled.access_control.access_tags:AccessTagsParser"


def make_cached_policy(granted_tags, ttl=60, timer=None):
    "A TagBasedAccessPolicy whose database lookups are counted fakes."
    policy = TagBasedAccessPolicy(
        provider="toy",
        access_tags_parser=GRANTED_TAGS_PARSER,
        granted_tags_cache_ttl=ttl,
    )
    if timer is not None:
        policy._granted_tags_cache = CompiledTagsCache(
            policy.GRANTED_TAGS_CACHE_MAX_SIZE, ttl, timer=timer
        )
    calls = {"grants": 0, "public": 0}

    async def fake_tags_from_scope(scope, identifier):
        calls["grants"] += 1
        return set(granted_tags)

    async def fake_public_tags():
        calls["public"] += 1
        return {"public"}

    policy.get_tags_from_scope = fake_tags_from_scope
    policy.get_public_tags = fake_public_tags
    return policy, calls


def make_cached_policy_principal(name="alice"):
    identity = SimpleNamespace(provider="toy", id=name)
    return SimpleNamespace(type="user", uuid=uuid.uuid4(), identities=[identity])


# A node-like object: the policy only checks hasattr(node, "access_tags").
TAGGED_NODE = SimpleNamespace(access_tags=frozenset())
REQUESTED_SCOPES = {"read:metadata"}
AUTHN_SCOPES = {"read:metadata", "read:data"}


@pytest.mark.asyncio
async def test_granted_tags_cache_reuses_computed_tag_set():
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    first = await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    second = await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 1  # second call was a cache hit
    assert set(first[0].tags) == {"beamline_x", "public", "user:alice"}
    assert first[0].tags == second[0].tags
    # A fresh filter instance per call: mutating one (as the server does when
    # resolving tag_ids per catalog database) must not leak into the other.
    assert first[0] is not second[0]
    first[0].tag_ids = (1, 2, 3)
    assert second[0].tag_ids is None


@pytest.mark.asyncio
async def test_granted_tags_cache_disabled_with_zero_ttl():
    policy, calls = make_cached_policy({"beamline_x"}, ttl=0)
    principal = make_cached_policy_principal()
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 2


def test_granted_tags_cache_rejects_negative_ttl():
    with pytest.raises(ValueError, match="non-negative"):
        TagBasedAccessPolicy(
            provider="toy",
            access_tags_parser=GRANTED_TAGS_PARSER,
            granted_tags_cache_ttl=-1,
        )


@pytest.mark.asyncio
async def test_granted_tags_cache_expires():
    timer = FakeTimer()
    policy, calls = make_cached_policy({"beamline_x"}, ttl=60, timer=timer)
    principal = make_cached_policy_principal()
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    timer.now += 59
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 1  # still fresh
    timer.now += 2  # past the 60 s window; a hit does NOT extend it
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 2


@pytest.mark.asyncio
async def test_granted_tags_cache_invalidated_by_version_change():
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    mark_compiled_tags_changed()
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 2


@pytest.mark.asyncio
async def test_granted_tags_not_cached_when_tags_change_during_lookup():
    "Tags read just before a recompile finished must not be served after it."
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    granted = {"old_grant"}

    async def tags_from_scope(scope, identifier):
        calls["grants"] += 1
        result = set(granted)  # what the query returns ...
        if calls["grants"] == 1:
            # ... and then a recompile revokes the grant, before the lookup
            # is done.
            granted.clear()
            granted.add("new_grant")
            mark_compiled_tags_changed()
        return result

    policy.get_tags_from_scope = tags_from_scope
    first = await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert "old_grant" in first[0].tags  # this request raced the recompile
    second = await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 2  # the outdated result was not cached
    assert "old_grant" not in second[0].tags
    assert "new_grant" in second[0].tags
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    assert calls["grants"] == 2  # the up-to-date result was


@pytest.mark.asyncio
async def test_granted_tags_cache_eviction_bounded(monkeypatch):
    monkeypatch.setattr(TagBasedAccessPolicy, "GRANTED_TAGS_CACHE_MAX_SIZE", 4)
    policy, _ = make_cached_policy({"beamline_x"})
    for i in range(10):
        await policy.filters(
            TAGGED_NODE,
            make_cached_policy_principal(f"user{i}"),
            None,
            AUTHN_SCOPES,
            set(REQUESTED_SCOPES),
        )
    assert len(policy._granted_tags_cache) == 4


@pytest.mark.asyncio
async def test_granted_tags_cache_separates_principals():
    policy, calls = make_cached_policy({"beamline_x"})
    alice = await policy.filters(
        TAGGED_NODE,
        make_cached_policy_principal("alice"),
        None,
        AUTHN_SCOPES,
        set(REQUESTED_SCOPES),
    )
    bob = await policy.filters(
        TAGGED_NODE,
        make_cached_policy_principal("bob"),
        None,
        AUTHN_SCOPES,
        set(REQUESTED_SCOPES),
    )
    assert calls["grants"] == 2
    assert "user:alice" in alice[0].tags and "user:bob" not in alice[0].tags
    assert "user:bob" in bob[0].tags and "user:alice" not in bob[0].tags


@pytest.mark.asyncio
async def test_granted_tags_cache_separates_requested_scopes():
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    await policy.filters(TAGGED_NODE, principal, None, AUTHN_SCOPES, {"read:metadata"})
    await policy.filters(TAGGED_NODE, principal, None, AUTHN_SCOPES, {"read:data"})
    assert calls["grants"] == 2
    await policy.filters(TAGGED_NODE, principal, None, AUTHN_SCOPES, {"read:data"})
    assert calls["grants"] == 2


@pytest.mark.asyncio
async def test_granted_tags_cache_shared_by_credentials_that_differ_in_other_scopes():
    """
    Two API keys of one principal share an entry when both cover the request.

    Of the credential's scopes, only whether they cover the requested scopes
    affects the granted tags (it decides the principal's own tag).
    """
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    first = await policy.filters(
        TAGGED_NODE, principal, None, {"read:metadata", "read:data"}, {"read:metadata"}
    )
    second = await policy.filters(
        TAGGED_NODE, principal, None, {"read:metadata", "write:data"}, {"read:metadata"}
    )
    assert calls["grants"] == 1
    assert first[0].tags == second[0].tags
    assert "user:alice" in second[0].tags


@pytest.mark.asyncio
async def test_granted_tags_cache_separates_credentials_that_lack_the_scope():
    "The principal's own tag is granted only to credentials that cover the request."
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    covering = await policy.filters(
        TAGGED_NODE, principal, None, {"read:metadata"}, {"read:metadata"}
    )
    lacking = await policy.filters(
        TAGGED_NODE, principal, None, {"read:data"}, {"read:metadata"}
    )
    assert calls["grants"] == 2  # not served from the other credential's entry
    assert "user:alice" in covering[0].tags
    assert "user:alice" not in lacking[0].tags
    # Each is served from its own entry afterwards, in either order.
    again_lacking = await policy.filters(
        TAGGED_NODE, principal, None, {"read:data"}, {"read:metadata"}
    )
    again_covering = await policy.filters(
        TAGGED_NODE, principal, None, {"read:metadata"}, {"read:metadata"}
    )
    assert calls["grants"] == 2
    assert "user:alice" not in again_lacking[0].tags
    assert "user:alice" in again_covering[0].tags


@pytest.mark.asyncio
async def test_granted_tags_cache_separates_api_key_tag_restrictions():
    "An API key restricted to some tags never sees an unrestricted entry."
    policy, calls = make_cached_policy({"beamline_x", "beamline_y"})
    principal = make_cached_policy_principal()
    unrestricted = await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    restricted = await policy.filters(
        TAGGED_NODE,
        principal,
        normalize_access_tags(["beamline_x"]),
        AUTHN_SCOPES,
        set(REQUESTED_SCOPES),
    )
    assert calls["grants"] == 2
    assert set(unrestricted[0].tags) == {
        "beamline_x",
        "beamline_y",
        "public",
        "user:alice",
    }
    assert set(restricted[0].tags) == {"beamline_x"}
    restricted_again = await policy.filters(
        TAGGED_NODE,
        principal,
        normalize_access_tags(["beamline_x"]),
        AUTHN_SCOPES,
        set(REQUESTED_SCOPES),
    )
    assert calls["grants"] == 2
    assert set(restricted_again[0].tags) == {"beamline_x"}


@pytest.mark.asyncio
async def test_granted_tags_cache_bypassed_for_admins():
    "Admins are not filtered at all, whatever is cached for the principal."
    policy, calls = make_cached_policy({"beamline_x"})
    principal = make_cached_policy_principal()
    await policy.filters(
        TAGGED_NODE, principal, None, AUTHN_SCOPES, set(REQUESTED_SCOPES)
    )
    as_admin = await policy.filters(
        TAGGED_NODE,
        principal,
        None,
        AUTHN_SCOPES | {"admin:apikeys"},
        set(REQUESTED_SCOPES),
    )
    assert as_admin is ALL_ACCESS


# ---- Tag-scopes cache (TagBasedAccessPolicy.allowed_scopes) ----
# The cache holds the scopes that one tag grants to one principal, derived
# from the same compiled tables as the granted tags and for as long.


def make_scopes_cached_policy(ttl=60):
    "A TagBasedAccessPolicy whose per-tag database lookups are counted fakes."
    policy = TagBasedAccessPolicy(
        provider="toy",
        access_tags_parser=GRANTED_TAGS_PARSER,
        granted_tags_cache_ttl=ttl,
    )
    grants = {
        ("beamline_x", "alice"): {"read:metadata", "read:data", "write:metadata"},
        ("beamline_x", "bob"): {"read:metadata"},
        ("open_data", "alice"): {"write:metadata"},
    }
    defined = {"beamline_x", "open_data", "public", "empty_tag"}
    public = {"open_data", "public"}
    calls = collections.Counter()

    async def fake_is_tag_public(tag):
        calls["public"] += 1
        return tag in public

    async def fake_is_tag_defined(tag):
        calls["defined"] += 1
        return tag in defined

    async def fake_scopes_from_tag(tag, identifier):
        calls["scopes"] += 1
        return set(grants.get((tag, identifier), ()))

    policy.is_tag_public = fake_is_tag_public
    policy.is_tag_defined = fake_is_tag_defined
    policy.get_scopes_from_tag = fake_scopes_from_tag
    return policy, calls, grants


def node_tagged(*tags):
    return SimpleNamespace(access_tags=frozenset(tags))


@pytest.mark.asyncio
async def test_tag_scopes_cache_reuses_scopes_of_a_tag():
    policy, calls, _ = make_scopes_cached_policy()
    alice = make_cached_policy_principal("alice")
    node = node_tagged("beamline_x")
    expected = {"read:metadata", "read:data", "write:metadata"}

    assert await policy.allowed_scopes(node, alice, None, AUTHN_SCOPES) == expected
    assert calls == {"public": 1, "defined": 1, "scopes": 1}
    # The same tag on another node, for the same principal: no lookup.
    assert (
        await policy.allowed_scopes(
            node_tagged("beamline_x", "undefined_tag"), alice, None, AUTHN_SCOPES
        )
        == expected
    )
    assert calls == {"public": 2, "defined": 2, "scopes": 1}  # only 'undefined_tag'
    await policy.allowed_scopes(node, alice, None, AUTHN_SCOPES)
    assert calls == {"public": 2, "defined": 2, "scopes": 1}


@pytest.mark.asyncio
async def test_tag_scopes_cache_matches_uncached_policy():
    "With and without the cache, and warm or cold, the scopes are the same."
    cached, _, _ = make_scopes_cached_policy()
    uncached, _, _ = make_scopes_cached_policy(ttl=0)
    principals = [
        make_cached_policy_principal("alice"),
        make_cached_policy_principal("bob"),
        None,
    ]
    nodes = [
        node_tagged(),
        node_tagged("beamline_x"),
        node_tagged("open_data"),
        node_tagged("public"),
        node_tagged("empty_tag"),
        node_tagged("undefined_tag"),
        node_tagged("user:alice"),
        node_tagged("beamline_x", "open_data", "public", "user:bob"),
    ]
    for _ in range(2):
        for principal in principals:
            for node in nodes:
                for authn_access_tags in (None, frozenset({"open_data", "user:alice"})):
                    args = (node, principal, authn_access_tags, AUTHN_SCOPES)
                    assert await cached.allowed_scopes(
                        *args
                    ) == await uncached.allowed_scopes(*args), args
    # Spot checks, so that the comparison is not of two wrong answers.
    alice, bob, anonymous = principals
    assert await cached.allowed_scopes(
        node_tagged("open_data"), alice, None, AUTHN_SCOPES
    ) == {"read:metadata", "read:data", "write:metadata"}
    assert await cached.allowed_scopes(
        node_tagged("open_data"), anonymous, None, AUTHN_SCOPES
    ) == {"read:metadata", "read:data"}
    assert (
        await cached.allowed_scopes(
            node_tagged("beamline_x"), anonymous, None, AUTHN_SCOPES
        )
        == set()
    )
    assert await cached.allowed_scopes(
        node_tagged("user:alice"), alice, None, AUTHN_SCOPES
    ) == {"read:metadata", "read:data"}
    assert (
        await cached.allowed_scopes(node_tagged("user:alice"), bob, None, AUTHN_SCOPES)
        == set()
    )


@pytest.mark.asyncio
async def test_tag_scopes_cache_separates_principals():
    policy, calls, _ = make_scopes_cached_policy()
    node = node_tagged("beamline_x")
    alice = make_cached_policy_principal("alice")
    bob = make_cached_policy_principal("bob")
    assert "write:metadata" in await policy.allowed_scopes(
        node, alice, None, AUTHN_SCOPES
    )
    assert await policy.allowed_scopes(node, bob, None, AUTHN_SCOPES) == {
        "read:metadata"
    }
    assert calls["scopes"] == 2


@pytest.mark.asyncio
async def test_tag_scopes_cache_disabled_with_zero_ttl():
    policy, calls, _ = make_scopes_cached_policy(ttl=0)
    alice = make_cached_policy_principal("alice")
    node = node_tagged("beamline_x")
    await policy.allowed_scopes(node, alice, None, AUTHN_SCOPES)
    await policy.allowed_scopes(node, alice, None, AUTHN_SCOPES)
    assert calls == {"public": 2, "defined": 2, "scopes": 2}


@pytest.mark.asyncio
async def test_tag_scopes_cache_invalidated_by_version_change():
    "A grant that the compiler revokes in this process is gone at once."
    policy, calls, grants = make_scopes_cached_policy()
    alice = make_cached_policy_principal("alice")
    node = node_tagged("beamline_x")
    assert "write:metadata" in await policy.allowed_scopes(
        node, alice, None, AUTHN_SCOPES
    )
    grants[("beamline_x", "alice")] = {"read:metadata"}
    assert "write:metadata" in await policy.allowed_scopes(
        node, alice, None, AUTHN_SCOPES
    )  # still cached
    mark_compiled_tags_changed()
    assert await policy.allowed_scopes(node, alice, None, AUTHN_SCOPES) == {
        "read:metadata"
    }


@pytest.mark.asyncio
async def test_tag_scopes_cache_bypassed_for_admins():
    policy, calls, _ = make_scopes_cached_policy()
    alice = make_cached_policy_principal("alice")
    scopes = await policy.allowed_scopes(
        node_tagged("beamline_x"), alice, None, {"admin:apikeys"}
    )
    assert scopes == policy.scopes
    assert not calls
    assert len(policy._tag_scopes_cache) == 0
