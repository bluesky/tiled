import hashlib
import logging
import secrets
import uuid as uuid_module
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

import jwt
from fastapi import (
    APIRouter,
    Depends,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    Security,
    WebSocket,
)
from fastapi.responses import RedirectResponse
from fastapi.security import (
    OAuth2PasswordBearer,
    OAuth2PasswordRequestForm,
    SecurityScopes,
)
from fastapi.security.api_key import APIKeyCookie, APIKeyHeader, APIKeyQuery
from fastapi.security.utils import get_authorization_scheme_param
from fastapi.templating import Jinja2Templates
from jwt import ExpiredSignatureError, PyJWTError
from pydantic import BaseModel
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy.orm import selectinload
from sqlalchemy.sql import func
from starlette.datastructures import URL
from starlette.status import (
    HTTP_204_NO_CONTENT,
    HTTP_400_BAD_REQUEST,
    HTTP_401_UNAUTHORIZED,
    HTTP_404_NOT_FOUND,
    HTTP_409_CONFLICT,
)

from tiled.access_control.scopes import NO_SCOPES, PUBLIC_SCOPES, SINGLE_USER_SCOPES
from tiled.authenticators import ProxiedOIDCAuthenticator

from ..access_control.protocols import normalize_access_tags
from ..authn_database import orm
from ..authn_database.core import (
    create_service,
    create_user,
    get_or_create_principal,
    latest_principal_activity,
    lookup_valid_api_key,
    lookup_valid_pending_session_by_device_code,
    lookup_valid_pending_session_by_user_code,
    lookup_valid_session,
)
from ..type_aliases import AccessTags
from ..utils import SHARE_TILED_PATH, SingleUserPrincipal
from . import schemas
from .connection_pool import get_database_session_factory
from .core import json_or_msgpack
from .dependencies import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE
from .protocols import ExternalAuthenticator, InternalAuthenticator, UserSessionState
from .settings import Settings, get_settings
from .utils import API_KEY_COOKIE_NAME, get_base_url

ALGORITHM = "HS256"

# Max API keys and Sessions allowed to Principal.
# This is here for at least two reasons:
# 1. Ensure that the routes which list API keys and sessions, which are
#    not paginated, returns in a reasonable time.
# 2. Avoid unintentional or intentional abuse.
API_KEY_LIMIT = 100
SESSION_LIMIT = 200

DEVICE_CODE_MAX_AGE = timedelta(minutes=15)
DEVICE_CODE_POLLING_INTERVAL = 5  # seconds


def utcnow():
    "UTC now with second resolution"
    return datetime.now(UTC).replace(microsecond=0)


class Token(BaseModel):
    access_token: str
    token_type: str


logger = logging.getLogger(__name__)


class TokenData(BaseModel):
    username: str | None = None


class StrictAPIKeyHeader(APIKeyHeader):
    # TODO: remove custom subclass https://github.com/bluesky/tiled/issues/921
    """
    APIKeyHeader does not enforce that the scheme matches the expected, potentially
    leading to the case where Bearer tokens are treated as API keys.
    Additionally strips the scheme, as expected by current handling.
    """

    async def __call__(self, request: Request) -> str | None:
        api_key: str | None = request.headers.get(self.model.name)
        scheme, param = get_authorization_scheme_param(api_key)
        if not scheme or scheme.lower() == "bearer":
            return self.check_api_key(None)
        if scheme.lower() != self.scheme_name.lower():
            raise HTTPException(
                status_code=HTTP_400_BAD_REQUEST,
                detail=(
                    "Authorization header must include the authorization type "
                    "followed by a space and then the secret, as in "
                    "'Bearer SECRET' or 'Apikey SECRET'. "
                ),
            )
        return self.check_api_key(param)


# The tokenUrl below is patched at app startup when we know it.
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="PLACEHOLDER", auto_error=False)


def create_access_token(data, secret_key, expires_delta):
    to_encode = data.copy()
    expire = utcnow() + expires_delta
    to_encode.update({"exp": expire, "type": "access"})
    encoded_jwt = jwt.encode(to_encode, secret_key, algorithm=ALGORITHM)
    return encoded_jwt


def create_refresh_token(session_id, secret_key, expires_delta):
    expire = utcnow() + expires_delta
    to_encode = {
        "type": "refresh",
        "sid": session_id,
        "exp": expire,
    }
    encoded_jwt = jwt.encode(to_encode, secret_key, algorithm=ALGORITHM)
    return encoded_jwt


def decode_token(
    token: str,
    secret_keys: list[str],
    proxied_authenticator: ProxiedOIDCAuthenticator | None = None,
) -> dict[str, Any]:
    credentials_exception = HTTPException(
        status_code=HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    # Try tiled-issued keys first (covers both normal auth and auth-code flow
    # tokens issued via create_tokens_from_session).
    for secret_key in secret_keys:
        try:
            payload = jwt.decode(token, secret_key, algorithms=[ALGORITHM])
            return payload
        except ExpiredSignatureError:
            raise
        except PyJWTError:
            continue
    # If none of the tiled keys worked, try the proxied authenticator
    # (e.g. tokens issued directly by an OIDC provider in the device code flow).
    if proxied_authenticator:
        try:
            return proxied_authenticator.decode_token(token)
        except ExpiredSignatureError:
            raise
        except PyJWTError as exc:
            # e.g. the token was signed by a key the provider has since
            # rotated out of its JWKS, so its expiry cannot even be checked.
            # Respond 401 (not 500) so that clients fall back to refreshing.
            raise credentials_exception from exc
    raise credentials_exception


async def get_api_key(
    api_key_query: str | None = Depends(APIKeyQuery(name="api_key", auto_error=False)),
    api_key_header: str | None = Depends(
        StrictAPIKeyHeader(
            name="Authorization",
            description="Prefix value with 'Apikey ' as in, 'Apikey SECRET'",
            scheme_name="Apikey",
            auto_error=False,
        )
    ),
    api_key_cookie: str | None = Depends(
        APIKeyCookie(name=API_KEY_COOKIE_NAME, auto_error=False)
    ),
) -> str | None:
    for api_key in [api_key_query, api_key_header, api_key_cookie]:
        if api_key is not None:
            return api_key
    return None


def headers_for_401(request: Request, security_scopes: SecurityScopes):
    # call directly from methods, rather than as a dependency, to avoid calling
    # when not needed.
    if security_scopes.scopes:
        authenticate_value = f'Bearer scope="{security_scopes.scope_str}"'
    else:
        authenticate_value = "Bearer"
    headers_for_401 = {
        "WWW-Authenticate": authenticate_value,
        "X-Tiled-Root": get_base_url(request),
    }
    return headers_for_401


async def get_decoded_access_token(
    request: Request,
    security_scopes: SecurityScopes,
    access_token: str = Depends(oauth2_scheme),
    settings: Settings = Depends(get_settings),
):
    if not access_token:
        return None
    try:
        payload = decode_token(
            access_token, settings.secret_keys, settings.authenticator
        )
    except ExpiredSignatureError:
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail="Access token has expired. Refresh token.",
            headers=headers_for_401(request, security_scopes),
        )
    return payload


async def get_session_state(decoded_access_token=Depends(get_decoded_access_token)):
    if decoded_access_token:
        return decoded_access_token.get("state")


def scopes_of_api_key(api_key_orm: orm.APIKey) -> set[str]:
    "The scopes that a valid API key confers, given the roles of its Principal."
    principal_scopes = set().union(
        *[role.scopes for role in api_key_orm.principal.roles]
    )
    # This intersection addresses the case where the Principal has
    # lost a scope that they had when this key was created.
    scopes = set(api_key_orm.scopes).intersection(principal_scopes | {"inherit"})
    if "inherit" in scopes:
        # The scope "inherit" is a metascope that confers all the
        # scopes for the Principal associated with this API,
        # resolved at access time.
        scopes.update(principal_scopes)
    return scopes


async def lookup_api_key_once(
    request: Request,
    api_key: str,
    db_factory: Callable[[], AsyncSession],
) -> orm.APIKey | None:
    """
    Look up the API key of a request in the database, once per request.

    The Principal, the scopes and the access tags of a request are separate
    dependencies, and the scopes are resolved again for the `Security` of each
    route. They all need the same record. It is looked up by the first of them
    and kept on the request for the others, which also means that they all
    judge the request by the same state of the database.

    Returns None if the API key is not valid. A valid key is marked as used.
    """
    looked_up = getattr(request.state, "api_key_lookup", None)
    if looked_up is not None and looked_up[0] == api_key:
        return looked_up[1]
    try:
        secret = bytes.fromhex(api_key)
    except Exception:
        # Not valid hex, therefore not a valid API key
        api_key_orm = None
    else:
        async with db_factory() as db:
            api_key_orm = await lookup_valid_api_key(db, secret)
            if api_key_orm is not None:
                api_key_orm.latest_activity = utcnow()
                await db.commit()
    request.state.api_key_lookup = (api_key, api_key_orm)
    return api_key_orm


async def get_access_tags_from_api_key(
    api_key: str, authenticated: bool, db: AsyncSession | None
) -> AccessTags | None:
    if not authenticated:
        # Tiled is in a "single user" mode with only one API key.
        # In this mode, there is no meaningful access tag limit.
        return None
    # Tiled is in a multi-user configuration with authentication providers.
    # We store the hashed value of the API key secret.
    try:
        secret = bytes.fromhex(api_key)
    except Exception:
        # access tag limit cannot be enforced without key information
        return None
    api_key_orm = await lookup_valid_api_key(db, secret)
    if api_key_orm is None:
        # access tag limit cannot be enforced without key information
        return None
    else:
        if (access_tags := api_key_orm.access_tags) is not None:
            access_tags = normalize_access_tags(access_tags)
        return access_tags


async def get_current_access_tags(
    request: Request,
    api_key: str | None = Depends(get_api_key),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
) -> AccessTags | None:
    if api_key is not None:
        if not request.app.state.authenticated:
            # Tiled is in a "single user" mode with only one API key.
            # In this mode, there is no meaningful access tag limit.
            return None
        api_key_orm = await lookup_api_key_once(request, api_key, db_factory)
        if api_key_orm is None or api_key_orm.access_tags is None:
            # access tag limit cannot be enforced without key information
            return None
        return normalize_access_tags(api_key_orm.access_tags)
    else:
        # Limits on access tags only available via API key auth
        return None


def websocket_credentials(
    authorization: str | None,
) -> tuple[str | None, str | None]:
    """Split a WebSocket Authorization header into (api_key, bearer_token).

    Mirrors StrictAPIKeyHeader: an unrecognized scheme is an error, but a
    scheme belonging to the *other* mechanism yields None so that the
    dependency handling it can pick it up.
    """
    if authorization is None:
        return None, None
    scheme, param = get_authorization_scheme_param(authorization)
    if scheme.lower() == "apikey":
        return param, None
    if scheme.lower() == "bearer":
        return None, param
    # The handshake is rejected with a bare status code; the detail below never
    # reaches the client, so log it where an operator can actually see it.
    logger.warning(
        "Rejecting WebSocket connection: unrecognized Authorization scheme %r",
        scheme,
    )
    raise HTTPException(
        status_code=HTTP_400_BAD_REQUEST,
        detail=(
            "Authorization header must include the authorization type "
            "followed by a space and then the secret, as in "
            "'Bearer SECRET' or 'Apikey SECRET'. "
        ),
    )


def get_api_key_websocket(
    authorization: Annotated[str | None, Header()] = None,
    api_key_query: str | None = Query(None, alias="api_key"),
) -> str | None:
    """Extract an API key from a WebSocket handshake.

    Accepts an 'Apikey SECRET' header or an api_key query parameter, for
    parity with the HTTP routes. A Bearer token is not an API key: it yields
    None here and is handled by get_decoded_access_token_websocket.
    """
    api_key, _ = websocket_credentials(authorization)
    return api_key if api_key is not None else api_key_query


def get_decoded_access_token_websocket(
    websocket: WebSocket,
    access_token: str | None = Query(None),
    authorization: Annotated[str | None, Header()] = None,
    settings: Settings = Depends(get_settings),
) -> dict | None:
    """Decode a JWT access token from a WebSocket handshake.

    Prefers a 'Bearer TOKEN' Authorization header, falling back to an
    access_token query parameter. Browsers cannot set headers on a WebSocket
    handshake, so the query parameter remains available for them, but clients
    that can send headers should, to keep tokens out of access logs.
    """
    _, bearer_token = websocket_credentials(authorization)
    token = bearer_token or access_token
    if not token:
        return None
    try:
        return decode_token(token, settings.secret_keys, settings.authenticator)
    except ExpiredSignatureError:
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail="Access token has expired. Refresh token.",
        )


async def get_current_access_tags_websocket(
    websocket: WebSocket,
    api_key: str | None = Depends(get_api_key_websocket),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
) -> AccessTags | None:
    if api_key is not None:
        async with db_factory() as db:
            return await get_access_tags_from_api_key(
                api_key, websocket.app.state.authenticated, db
            )
    else:
        # Limits on access tags only available via API key auth
        return None


async def move_api_key(request: Request, api_key: str | None = Depends(get_api_key)):
    """
    Move API key from query parameter to cookie.

    When a URL with an API key in the query parameter is opened in a browser,
    the API key is set as a cookie so that subsequent requests from the browser
    are authenticated. (This approach was inspired by Jupyter notebook.)
    """
    if ("api_key" in request.query_params) and (
        request.cookies.get(API_KEY_COOKIE_NAME) != api_key
    ):
        request.state.cookies_to_set.append(
            {"key": API_KEY_COOKIE_NAME, "value": api_key}
        )


async def get_scopes_from_api_key(
    api_key: str, settings: Settings, authenticated: bool, db: AsyncSession | None
) -> Sequence[str]:
    if not authenticated:
        # Tiled is in a "single user" mode with only one API key.
        return (
            SINGLE_USER_SCOPES
            if secrets.compare_digest(api_key, settings.single_user_api_key)
            else set()
        )
    # Tiled is in a multi-user configuration with authentication providers.
    # We store the hashed value of the API key secret.
    # By comparing hashes we protect against timing attacks.
    # By storing only the hash of the (high-entropy) secret
    # we reduce the value of that an attacker can extracted from a
    # stolen database backup.
    try:
        secret = bytes.fromhex(api_key)
    except Exception:
        return NO_SCOPES
    api_key_orm = await lookup_valid_api_key(db, secret)
    if api_key_orm is None:
        return NO_SCOPES
    return scopes_of_api_key(api_key_orm)


def _extract_scopes(
    decoded_access_token: dict[str, Any],
    authenticator: ProxiedOIDCAuthenticator | None,
) -> set[str]:
    """Extract scopes from a decoded access token.

    Tiled-minted tokens (auth code flow) store scopes as a list under "scp".
    OIDC-provider tokens (device code flow) store them as a space-separated
    string under "scope".  Handle both.
    """
    if "scope" in decoded_access_token:
        return set(decoded_access_token["scope"].split())
    if "scp" in decoded_access_token:
        scp = decoded_access_token["scp"]
        return set(scp) if isinstance(scp, list) else set(scp.split())
    return set()


async def get_current_scopes(
    request: Request,
    decoded_access_token: dict[str, Any] | None = Depends(get_decoded_access_token),
    api_key: str | None = Depends(get_api_key),
    settings: Settings = Depends(get_settings),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
) -> set[str]:
    if api_key is not None:
        if not request.app.state.authenticated:
            return await get_scopes_from_api_key(api_key, settings, False, None)
        api_key_orm = await lookup_api_key_once(request, api_key, db_factory)
        if api_key_orm is None:
            return NO_SCOPES
        return scopes_of_api_key(api_key_orm)
    elif decoded_access_token is not None:
        token_scopes = _extract_scopes(decoded_access_token, settings.authenticator)
        if isinstance(settings.authenticator, ProxiedOIDCAuthenticator):
            query = select(orm.Principal).options(selectinload(orm.Principal.roles))
            if "sub_typ" in decoded_access_token:
                # Minted by Tiled: the subject is the principal's UUID.
                query = query.filter(
                    orm.Principal.uuid
                    == uuid_module.UUID(hex=decoded_access_token["sub"])
                )
            else:
                # Minted by the provider: the subject is the user's identity
                # there (any string, e.g. an ORCID iD), as in
                # get_current_principal.
                identity_id = (
                    decoded_access_token.get("user") or decoded_access_token["sub"]
                )
                query = query.join(orm.Identity).filter(
                    orm.Identity.id == identity_id,
                    orm.Identity.provider == request.app.state.provider,
                )
            async with db_factory() as db:
                principal_orm = (await db.execute(query)).scalar()
            if principal_orm:
                role_scopes = set().union(
                    *[role.scopes for role in principal_orm.roles]
                )
                return token_scopes | role_scopes
        return token_scopes
    else:
        return PUBLIC_SCOPES if settings.allow_anonymous_access else NO_SCOPES


async def get_current_scopes_websocket(
    websocket: WebSocket,
    api_key: str | None = Depends(get_api_key_websocket),
    decoded_access_token: dict | None = Depends(get_decoded_access_token_websocket),
    settings: Settings = Depends(get_settings),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
) -> set[str]:
    if api_key is not None:
        async with db_factory() as db:
            return await get_scopes_from_api_key(
                api_key, settings, websocket.app.state.authenticated, db
            )
    elif decoded_access_token is not None:
        return _extract_scopes(decoded_access_token, settings.authenticator)
    else:
        return PUBLIC_SCOPES if settings.allow_anonymous_access else NO_SCOPES


async def authenticate_websocket_first_message(
    websocket: WebSocket,
    message: dict,
    settings: Settings,
    db_factory: Callable,
) -> tuple[bool, schemas.Principal | None, set | None, set]:
    """Authenticate a WebSocket connection from a 'first message' payload.

    Supports two credential types:
      {"type": "auth", "access_token": "..."}
      {"type": "auth", "api_key": "..."}

    Returns (success, principal, access_tags, scopes). ``success`` is True if
    credentials were valid, False otherwise.  ``principal`` may legitimately
    be None in single-user API-key mode even when auth succeeds.
    """
    api_key = message.get("api_key")
    access_token = message.get("access_token")

    if api_key is not None:
        try:
            async with db_factory() as db:
                principal = await get_current_principal_from_api_key(
                    api_key, websocket.app.state.authenticated, db, settings
                )
        except HTTPException:
            return False, None, None, NO_SCOPES
        if (principal is None) and websocket.app.state.authenticated:
            # In multi-user mode, None principal means key not found.
            return False, None, None, NO_SCOPES
        async with db_factory() as db:
            access_tags = await get_access_tags_from_api_key(
                api_key, websocket.app.state.authenticated, db
            )
        async with db_factory() as db:
            scopes = await get_scopes_from_api_key(
                api_key, settings, websocket.app.state.authenticated, db
            )
        return True, principal, access_tags, scopes
    elif access_token is not None:
        try:
            decoded = decode_token(
                access_token, settings.secret_keys, settings.authenticator
            )
        except Exception:
            return False, None, None, NO_SCOPES
        if isinstance(settings.authenticator, ProxiedOIDCAuthenticator):
            # Tiled-minted tokens (auth code flow) include "sub_typ" and "ids";
            # Entra-minted tokens (device code flow) do not.
            if "sub_typ" in decoded:
                principal = schemas.Principal(
                    uuid=uuid_module.UUID(hex=decoded["sub"]),
                    type=decoded["sub_typ"],
                    identities=[
                        schemas.Identity(id=identity["id"], provider=identity["idp"])
                        for identity in decoded["ids"]
                    ],
                )
            else:
                principal = schemas.Principal(
                    uuid=uuid_module.UUID(hex=decoded["sub"]),
                    type=schemas.PrincipalType.user,
                    identities=[],
                    access_token=access_token,
                )
            scopes = _extract_scopes(decoded, settings.authenticator)
        else:
            principal = schemas.Principal(
                uuid=uuid_module.UUID(hex=decoded["sub"]),
                type=decoded["sub_typ"],
                identities=[
                    schemas.Identity(id=identity["id"], provider=identity["idp"])
                    for identity in decoded["ids"]
                ],
                access_token=access_token,
            )
            scopes = set(decoded["scp"])
        return True, principal, None, scopes
    else:
        return False, None, None, NO_SCOPES


async def check_scopes(
    request: Request,
    security_scopes: SecurityScopes,
    scopes: set[str] = Depends(get_current_scopes),
    settings: Settings = Depends(get_settings),
) -> None:
    # Authorization is enforced per-endpoint: the request must carry the scopes
    # that this specific endpoint requires (`security_scopes`).
    if not set(security_scopes.scopes).issubset(scopes):
        raise HTTPException(
            status_code=HTTP_401_UNAUTHORIZED,
            detail=(
                "Not enough permissions. "
                f"Requires scopes {security_scopes.scopes}. "
                f"Request had scopes {list(scopes)}"
            ),
            headers=headers_for_401(request, security_scopes),
        )


async def get_current_principal_from_api_key(
    api_key: str, authenticated: bool, db: AsyncSession, settings: Settings
):
    if authenticated:
        # Tiled is in a multi-user configuration with authentication providers.
        # We store the hashed value of the API key secret.
        # By comparing hashes we protect against timing attacks.
        # By storing only the hash of the (high-entropy) secret
        # we reduce the value of that an attacker can extracted from a
        # stolen database backup.
        try:
            secret = bytes.fromhex(api_key)
        except Exception:
            # Not valid hex, therefore not a valid API key
            return None

        api_key_orm = await lookup_valid_api_key(db, secret)
        if api_key_orm is not None:
            api_key_orm.latest_activity = utcnow()
            await db.commit()
            return api_key_orm.principal
        else:
            return None
    else:
        # Tiled is in a "single user" mode with only one API key.
        if secrets.compare_digest(api_key, settings.single_user_api_key):
            # Valid single-user API key - return None to indicate valid single user
            return None
        else:
            # Invalid single-user API key - raise exception directly
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Invalid API key"
            )


async def get_current_principal_websocket(
    websocket: WebSocket,
    api_key: str | None = Depends(get_api_key_websocket),
    access_token: str | None = Query(None),
    authorization: Annotated[str | None, Header()] = None,
    decoded_access_token: dict | None = Depends(get_decoded_access_token_websocket),
    settings: Settings = Depends(get_settings),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
):
    # Same precedence as get_decoded_access_token_websocket, so the raw token
    # handed to the access policy is the one that was decoded.
    access_token = websocket_credentials(authorization)[1] or access_token
    if api_key is not None:
        async with db_factory() as db:
            principal = await get_current_principal_from_api_key(
                api_key, websocket.app.state.authenticated, db, settings
            )
        if (principal is None) and websocket.app.state.authenticated:
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Invalid API key"
            )
        return principal
    elif decoded_access_token is not None:
        if "sub_typ" in decoded_access_token:
            # Token minted by Tiled's OAuth2 implementation
            principal = schemas.Principal(
                uuid=uuid_module.UUID(hex=decoded_access_token["sub"]),
                type=decoded_access_token["sub_typ"],
                identities=[
                    schemas.Identity(id=identity["id"], provider=identity["idp"])
                    for identity in decoded_access_token["ids"]
                ],
            )
        else:
            # Token minted by external OIDC provider
            identity_id = (
                decoded_access_token.get("user") or decoded_access_token["sub"]
            )
            provider = websocket.app.state.provider
            async with db_factory() as db:
                principal_orm = await get_or_create_principal(
                    db,
                    provider,
                    identity_id,
                )
            principal = schemas.Principal(
                uuid=principal_orm.uuid,
                type=schemas.PrincipalType.user,
                identities=[schemas.Identity(id=identity_id, provider=provider)],
                access_token=access_token,
            )
        return principal
    else:
        if settings.allow_anonymous_access:
            return None
        else:
            # No credentials provided. Return None to allow the WebSocket
            # endpoint to attempt "first message" authentication. See Issue #1138.
            return None


async def get_current_principal(
    request: Request,
    security_scopes: SecurityScopes,
    access_token: str = Depends(oauth2_scheme),
    decoded_access_token: str = Depends(get_decoded_access_token),
    api_key: str = Depends(get_api_key),
    settings: Settings = Depends(get_settings),
    db_factory: Callable[[], AsyncSession | None] = Depends(
        get_database_session_factory
    ),
    _=Depends(move_api_key),
) -> schemas.Principal | None:
    """
    Get current Principal from:
    - API key in 'api_key' query parameter
    - API key in header 'Authorization: Apikey ...'
    - API key in cookie 'tiled_api_key'
    - OAuth2 JWT access token in header 'Authorization: Bearer ...'

    If anonymous access is allowed, Principal will be `None`.
    If the server is configured with a "single-user API key", then
    the Principal will also be `None` - but is differentiated for
    logging with a SingleUserPrincipal sentinel
    """
    if api_key is not None:
        if request.app.state.authenticated:
            api_key_orm = await lookup_api_key_once(request, api_key, db_factory)
            if api_key_orm is None:
                raise HTTPException(
                    status_code=HTTP_401_UNAUTHORIZED,
                    detail="Invalid API key",
                    headers=headers_for_401(request, security_scopes),
                )
            principal = api_key_orm.principal
        else:
            # Single-user mode: None for the valid API key, 401 for any other.
            principal = await get_current_principal_from_api_key(
                api_key, False, None, settings
            )
    elif decoded_access_token is not None:
        if "sub_typ" in decoded_access_token:
            # Token minted by Tiled's OAuth2 implementation
            principal = schemas.Principal(
                uuid=uuid_module.UUID(hex=decoded_access_token["sub"]),
                type=decoded_access_token["sub_typ"],
                identities=[
                    schemas.Identity(id=identity["id"], provider=identity["idp"])
                    for identity in decoded_access_token["ids"]
                ],
            )
        else:
            # Token minted by external OIDC provider
            identity_id = (
                decoded_access_token.get("user") or decoded_access_token["sub"]
            )
            provider = request.app.state.provider
            async with db_factory() as db:
                principal = await get_or_create_principal(
                    db,
                    provider,
                    identity_id,
                )
            principal = schemas.Principal(
                uuid=principal.uuid,
                type=schemas.PrincipalType.user,
                identities=[schemas.Identity(id=identity_id, provider=provider)],
                access_token=access_token,
            )
    else:
        # No form of authentication is present.
        principal = None
    # This is used to pass the currently-authenticated principal into the logger.
    is_apikey_single_user = api_key is not None and not request.app.state.authenticated
    request.state.principal = (
        principal if not is_apikey_single_user else SingleUserPrincipal
    )
    return principal


async def create_pending_session(db: AsyncSession):
    device_code = secrets.token_bytes(32)
    hashed_device_code = hashlib.sha256(device_code).digest()
    for _ in range(3):
        user_code = secrets.token_hex(4).upper()  # 8 digit code
        pending_session = orm.PendingSession(
            user_code=user_code,
            hashed_device_code=hashed_device_code,
            expiration_time=utcnow() + DEVICE_CODE_MAX_AGE,
        )
        db.add(pending_session)
        try:
            await db.commit()
        except IntegrityError:
            # Since the user_code is short, we cannot completely dismiss the
            # possibility of a collission. Retry.
            continue
        break
    formatted_user_code = f"{user_code[:4]}-{user_code[4:]}"
    return {
        "user_code": formatted_user_code,
        "device_code": device_code.hex(),
    }


async def create_session(
    settings: Settings,
    db: AsyncSession,
    identity_provider,
    id,
    state: UserSessionState = None,
):
    # Have we seen this Identity before?
    identity = (
        await db.execute(
            select(orm.Identity)
            .options(selectinload(orm.Identity.principal))
            .filter(orm.Identity.id == id)
            .filter(orm.Identity.provider == identity_provider)
        )
    ).scalar()
    now = utcnow()
    if identity is None:
        # We have not. Make a new Principal and link this new Identity to it.
        # TODO Confirm that the user intends to create a new Principal here.
        # Give them the opportunity to link an existing Principal instead.
        principal = await create_user(db, identity_provider, id)
        (new_identity,) = principal.identities
        new_identity.latest_login = now
    else:
        identity.latest_login = now
        principal = identity.principal
    session_count = (
        await db.execute(
            select(func.count())
            .select_from(orm.Session)
            .join(orm.Principal)
            .filter(orm.Principal.id == principal.id)
        )
    ).scalar()
    if session_count >= SESSION_LIMIT:
        raise HTTPException(
            400,
            f"This Principal already has {session_count} sessions which is greater "
            f"than or equal to the maximum number allowed, {SESSION_LIMIT}. "
            "Some Sessions must be closed before creating new ones.",
        )
    session = orm.Session(
        principal_id=principal.id,
        expiration_time=utcnow() + settings.session_max_age,
        state=state or {},
    )
    db.add(session)
    await db.commit()
    # Reload to select Principal and Identities.
    fully_loaded_session = (
        await db.execute(
            select(orm.Session)
            .options(
                selectinload(orm.Session.principal).selectinload(
                    orm.Principal.identities
                ),
            )
            .filter(orm.Session.id == session.id)
        )
    ).scalar()
    return fully_loaded_session


async def create_tokens_from_session(
    settings: Settings, db: AsyncSession, session, provider
):
    # Provide enough information in the access token to reconstruct Principal
    # and its Identities sufficient for access policy enforcement without a
    # database hit.
    principal = session.principal
    data = {
        "sub": principal.uuid.hex,
        "sub_typ": principal.type,  # Why is this str and not Enum?
        "scp": list(set().union(*[role.scopes for role in principal.roles])),
        "state": session.state,
        "ids": [
            {"id": identity.id, "idp": identity.provider}
            for identity in principal.identities
        ],
    }
    access_token = create_access_token(
        data=data,
        expires_delta=settings.access_token_max_age,
        secret_key=settings.secret_keys[0],  # Use the *first* secret key to encode.
    )
    refresh_token = create_refresh_token(
        session_id=session.uuid.hex,
        expires_delta=settings.refresh_token_max_age,
        secret_key=settings.secret_keys[0],  # Use the *first* secret key to encode.
    )
    # Include the identity. This is not stored as part of the session.
    # Once you are logged in, it does not matter *how* you logged in.
    # But in order to enable UIs to display a sensible username we provide
    # this information alongside the tokens only when the session is first created.
    identity = (
        await db.execute(
            select(orm.Identity)
            .filter(orm.Identity.principal == principal)
            .filter(orm.Identity.provider == provider)
        )
    ).scalar()
    return {
        "access_token": access_token,
        "expires_in": settings.access_token_max_age.total_seconds(),
        "refresh_token": refresh_token,
        "refresh_token_expires_in": settings.refresh_token_max_age.total_seconds(),
        "token_type": "bearer",
        "identity": {"id": identity.id, "provider": provider},
        "principal": principal.uuid.hex,
    }


def add_external_routes(
    router: APIRouter, provider: str, authenticator: ExternalAuthenticator
):
    if not SHARE_TILED_PATH:
        raise Exception(
            "Static assets could not be found and are required for "
            "setting up external OAuth authentication."
        )
    templates = Jinja2Templates(Path(SHARE_TILED_PATH, "templates"))

    "Build an auth_code route function for this Authenticator."

    @router.get(f"/provider/{provider}/code")
    async def auth_code_route(
        request: Request,
        response: Response,
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        request.state.endpoint = "auth"
        user_session_state: UserSessionState | None = await authenticator.authenticate(
            request
        )
        if not user_session_state:
            if authenticator.redirect_on_failure:
                return RedirectResponse(
                    status_code=302, url=authenticator.redirect_on_failure
                )
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Authentication failure"
            )
        async with db_factory() as db:
            session = await create_session(
                settings,
                db,
                provider,
                user_session_state.user_name,
                user_session_state.state,
            )
            tokens = await create_tokens_from_session(settings, db, session, provider)
            if authenticator.redirect_on_success:
                params = {
                    "access_token": tokens["access_token"],
                    "refresh_token": tokens["refresh_token"],
                    "identity.id": tokens["identity"]["id"],
                    "identity.provider": tokens["identity"]["provider"],
                    "principal": tokens["principal"],
                }
                if "state" in request.query_params:
                    params["state"] = request.query_params["state"]
                redirect_url = URL(
                    authenticator.redirect_on_success
                ).include_query_params(**params)
                return RedirectResponse(status_code=302, url=str(redirect_url))
            else:
                return tokens

    @router.get(f"/provider/{provider}/authorize")
    async def authorize_redirect_route(
        request: Request,
        state: str | None = Query(None),
    ):
        """Redirect browser to OAuth provider for authentication."""

        redirect_uri = f"{get_base_url(request)}/auth/provider/{provider}/code"

        scopes = {"openid"}
        scopes.update(getattr(authenticator, "extra_scopes", []))
        params = {
            "client_id": authenticator.client_id,
            "response_type": "code",
            "scope": " ".join(sorted(scopes)),
            "redirect_uri": redirect_uri,
            "prompt": "login",
        }
        if state:
            params["state"] = state

        auth_url = authenticator.authorization_endpoint.copy_with(params=params)
        return RedirectResponse(url=str(auth_url))

    "Build an /authorize route function for this Authenticator."

    @router.post(f"/provider/{provider}/authorize")
    async def device_code_authorize_route(
        request: Request,
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        request.state.endpoint = "auth"
        async with db_factory() as db:
            pending_session = await create_pending_session(db)
        verification_uri = f"{get_base_url(request)}/auth/provider/{provider}/token"
        authorization_uri = authenticator.authorization_endpoint.copy_with(
            params={
                "client_id": authenticator.client_id,
                "response_type": "code",
                "scope": "openid",
                "redirect_uri": f"{get_base_url(request)}/auth/provider/{provider}/device_code",
            }
        )
        return {
            "authorization_uri": str(
                authorization_uri
            ),  # URL that user should visit in browser
            "verification_uri": str(
                verification_uri
            ),  # URL that terminal client will poll
            "interval": DEVICE_CODE_POLLING_INTERVAL,  # suggested polling interval
            "device_code": pending_session["device_code"],
            "expires_in": DEVICE_CODE_MAX_AGE,  # seconds
            "user_code": pending_session["user_code"],
        }

    @router.get(f"/provider/{provider}/device_code")
    async def device_code_user_code_form_route(
        request: Request,
        code: str,
    ):
        action = (
            f"{get_base_url(request)}/auth/provider/{provider}/device_code?code={code}"
        )
        return templates.TemplateResponse(
            request,
            "device_code_form.html",
            {
                "code": code,
                "action": action,
            },
        )

    "Build an /authorize route function for this Authenticator."

    @router.post(f"/provider/{provider}/device_code")
    async def device_code_user_code_submit_route(
        request: Request,
        code: str = Form(),
        user_code: str = Form(),
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        request.state.endpoint = "auth"
        action = (
            f"{get_base_url(request)}/auth/provider/{provider}/device_code?code={code}"
        )
        normalized_user_code = user_code.upper().replace("-", "").strip()
        async with db_factory() as db:
            pending_session = await lookup_valid_pending_session_by_user_code(
                db, normalized_user_code
            )
            if pending_session is None:
                message = "Invalid user code. It may have been mistyped, or the pending request may have expired."
                return templates.TemplateResponse(
                    request,
                    "device_code_form.html",
                    {
                        "code": code,
                        "action": action,
                        "message": message,
                    },
                    status_code=HTTP_401_UNAUTHORIZED,
                )
            user_session_state: (
                UserSessionState | None
            ) = await authenticator.authenticate(request)
            if not user_session_state:
                return templates.TemplateResponse(
                    request,
                    "device_code_failure.html",
                    {
                        "message": (
                            "User code was correct but authentication with third party failed. "
                            "Ask administrator to see logs for details."
                        ),
                    },
                    status_code=HTTP_401_UNAUTHORIZED,
                )
            session = await create_session(
                settings,
                db,
                provider,
                user_session_state.user_name,
                user_session_state.state,
            )
            pending_session.session_id = session.id
            db.add(pending_session)
            await db.commit()
        return templates.TemplateResponse(
            request,
            "device_code_success.html",
            {
                "interval": DEVICE_CODE_POLLING_INTERVAL,
            },
        )

    "Build an /authorize route function for this Authenticator."

    @router.post(f"/provider/{provider}/token")
    async def device_code_token_route(
        request: Request,
        body: schemas.DeviceCode,
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        request.state.endpoint = "auth"
        device_code_hex = body.device_code
        try:
            device_code = bytes.fromhex(device_code_hex)
        except Exception:
            # Not valid hex, therefore not a valid device_code
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Invalid device code"
            )
        async with db_factory() as db:
            pending_session = await lookup_valid_pending_session_by_device_code(
                db, device_code
            )
            if pending_session is None:
                raise HTTPException(
                    404,
                    detail="No such device_code. The pending request may have expired.",
                )
            if pending_session.session_id is None:
                raise HTTPException(
                    HTTP_400_BAD_REQUEST, {"error": "authorization_pending"}
                )
            session = pending_session.session
            # The pending session can only be used once.
            await db.delete(pending_session)
            await db.commit()
            tokens = await create_tokens_from_session(settings, db, session, provider)
        return tokens


def add_internal_routes(
    router: APIRouter, provider: str, authenticator: InternalAuthenticator
):
    "Register a handle_credentials route function for this Authenticator."

    @router.post(f"/provider/{provider}/token")
    async def handle_credentials_route(
        request: Request,
        form_data: OAuth2PasswordRequestForm = Depends(),
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        request.state.endpoint = "auth"
        user_session_state: UserSessionState | None = await authenticator.authenticate(
            username=form_data.username, password=form_data.password
        )
        if not user_session_state or not user_session_state.user_name:
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED,
                detail="Incorrect username or password",
                headers={"WWW-Authenticate": "Bearer"},
            )
        async with db_factory() as db:
            session = await create_session(
                settings,
                db,
                provider,
                user_session_state.user_name,
                state=user_session_state.state,
            )
            tokens = await create_tokens_from_session(settings, db, session, provider)
        return tokens


async def generate_apikey(db: AsyncSession, principal, apikey_params, request):
    if apikey_params.scopes is None:
        scopes = ["inherit"]
    else:
        scopes = apikey_params.scopes
    principal_scopes = set().union(*[role.scopes for role in principal.roles])
    if not set(scopes).issubset(principal_scopes | {"inherit"}):
        raise HTTPException(
            403,
            (
                f"Requested scopes {apikey_params.scopes} must be a subset of the "
                f"principal's scopes {list(principal_scopes)}."
            ),
        )
    scopes_no_tag_restrict = {"admin:apikeys", "inherit"}
    if (access_tags := apikey_params.access_tags) is not None:
        if any(scope in scopes for scope in scopes_no_tag_restrict):
            raise HTTPException(
                403,
                (
                    f"Requested scopes {scopes} contain scopes "
                    f"{scopes_no_tag_restrict.intersection(scopes)}, "
                    f"which cannot be combined with access tag restrictions."
                ),
            )
    if apikey_params.expires_in is not None:
        expiration_time = utcnow() + timedelta(seconds=apikey_params.expires_in)
    else:
        expiration_time = None
    # The standard 32 byes of entropy,
    # plus 4 more for extra safety since we store the first eight HEX chars.
    secret = secrets.token_bytes(4 + 32)
    hashed_secret = hashlib.sha256(secret).digest()
    keys_count = (
        await db.execute(
            select(func.count())
            .select_from(orm.APIKey)
            .join(orm.Principal)
            .filter(orm.Principal.id == principal.id)
        )
    ).scalar()
    if keys_count >= API_KEY_LIMIT:
        raise HTTPException(
            400,
            f"This Principal already has {keys_count} API keys which is greater "
            f"than or equal to the maximum number allowed, {API_KEY_LIMIT}. "
            "Some API keys must be deleted before creating new ones.",
        )
    new_key = orm.APIKey(
        principal_id=principal.id,
        expiration_time=expiration_time,
        note=apikey_params.note,
        scopes=scopes,
        access_tags=access_tags,
        first_eight=secret.hex()[:8],
        hashed_secret=hashed_secret,
    )
    db.add(new_key)
    await db.commit()
    # db.refresh(new_key)
    return json_or_msgpack(
        request,
        schemas.APIKeyWithSecret.from_orm(new_key, secret=secret.hex()).model_dump(),
    )


def authentication_router() -> APIRouter:
    router = APIRouter()

    @router.get(
        "/principal",
        response_model=schemas.Principal,
    )
    async def principal_list(
        request: Request,
        offset: int | None = Query(0, alias="page[offset]", ge=0),
        limit: int | None = Query(
            DEFAULT_PAGE_SIZE, alias="page[limit]", ge=0, le=MAX_PAGE_SIZE
        ),
        principal: schemas.Principal | None = Depends(get_current_principal),
        _=Security(check_scopes, scopes=["read:principals"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "List Principals (users and services)."
        request.state.endpoint = "auth"
        async with db_factory() as db:
            principal_orms = (
                (
                    await db.execute(
                        select(orm.Principal)
                        .order_by(orm.Principal.id)
                        .offset(offset)
                        .limit(limit)
                        .options(
                            selectinload(orm.Principal.identities),
                            selectinload(orm.Principal.roles),
                            selectinload(orm.Principal.api_keys),
                            selectinload(orm.Principal.sessions),
                        )
                    )
                )
                .unique()
                .all()
            )
            principals = []
            for (principal_orm,) in principal_orms:
                latest_activity = await latest_principal_activity(db, principal_orm)
                principal = schemas.Principal.from_orm(
                    principal_orm, latest_activity
                ).model_dump()
                principals.append(principal)
        return json_or_msgpack(request, principals)

    @router.post(
        "/principal",
        response_model=schemas.Principal,
    )
    async def create_service_principal(
        request: Request,
        principal: schemas.Principal | None = Depends(get_current_principal),
        _=Security(check_scopes, scopes=["write:principals"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
        role: str = Query(...),
    ):
        "Create a principal for a service account."

        async with db_factory() as db:
            principal_orm = await create_service(db, role)

            # Reload to select Principal and Identities.
            fully_loaded_principal_orm = (
                await db.execute(
                    select(orm.Principal)
                    .options(
                        selectinload(orm.Principal.identities),
                        selectinload(orm.Principal.roles),
                        selectinload(orm.Principal.api_keys),
                        selectinload(orm.Principal.sessions),
                    )
                    .filter(orm.Principal.id == principal_orm.id)
                )
            ).scalar()

        principal = schemas.Principal.from_orm(fully_loaded_principal_orm).model_dump()
        request.state.endpoint = "auth"

        return json_or_msgpack(request, principal)

    @router.get(
        "/principal/{uuid}",
        response_model=schemas.Principal,
    )
    async def principal(
        request: Request,
        uuid: uuid_module.UUID,
        _=Security(check_scopes, scopes=["read:principals"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Get information about one Principal (user or service)."
        request.state.endpoint = "auth"
        async with db_factory() as db:
            principal_orm = (
                await db.execute(
                    select(orm.Principal)
                    .filter(orm.Principal.uuid == uuid)
                    .options(
                        selectinload(orm.Principal.identities),
                        selectinload(orm.Principal.roles),
                        selectinload(orm.Principal.api_keys),
                        selectinload(orm.Principal.sessions),
                    )
                )
            ).scalar()
            if principal_orm is None:
                raise HTTPException(
                    status_code=HTTP_404_NOT_FOUND, detail=f"No such Principal {uuid}"
                )
            latest_activity = await latest_principal_activity(db, principal_orm)

        return json_or_msgpack(
            request,
            schemas.Principal.from_orm(principal_orm, latest_activity).model_dump(),
        )

    @router.delete(
        "/principal/{uuid}/apikey",
        response_model=schemas.Principal,
    )
    async def revoke_apikey_for_principal(
        request: Request,
        uuid: uuid_module.UUID,
        first_eight: str,
        _=Security(check_scopes, scopes=["admin:apikeys"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Allow Tiled Admins to delete any user's apikeys e.g."
        request.state.endpoint = "auth"
        async with db_factory() as db:
            api_key_orm = (
                await db.execute(
                    select(orm.APIKey).filter(orm.APIKey.first_eight == first_eight[:8])
                )
            ).scalar()
            if (api_key_orm is None) or (api_key_orm.principal.uuid != uuid):
                raise HTTPException(
                    404,
                    f"The principal {uuid} has no such API key.",
                )
            await db.delete(api_key_orm)
            await db.commit()

        return Response(status_code=HTTP_204_NO_CONTENT)

    @router.post(
        "/principal/{uuid}/apikey",
        response_model=schemas.APIKeyWithSecret,
    )
    async def apikey_for_principal(
        request: Request,
        uuid: uuid_module.UUID,
        apikey_params: schemas.APIKeyRequestParams,
        principal: schemas.Principal | None = Depends(get_current_principal),
        _=Security(check_scopes, scopes=["admin:apikeys"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Generate an API key for a Principal."
        request.state.endpoint = "auth"
        async with db_factory() as db:
            principal = (
                await db.execute(
                    select(orm.Principal).filter(orm.Principal.uuid == uuid)
                )
            ).scalar()
            if principal is None:
                raise HTTPException(
                    404, f"Principal {uuid} does not exist or insufficient permissions."
                )
            return await generate_apikey(db, principal, apikey_params, request)

    @router.post("/session/refresh", response_model=schemas.AccessAndRefreshTokens)
    async def refresh_session(
        request: Request,
        refresh_token: schemas.RefreshToken,
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Obtain a new access token and refresh token."
        request.state.endpoint = "auth"
        async with db_factory() as db:
            new_tokens = await slide_session(refresh_token.refresh_token, settings, db)
        return new_tokens

    @router.post("/session/revoke")
    async def revoke_session(
        request: Request,
        refresh_token: schemas.RefreshToken,
        settings: Settings = Depends(get_settings),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Mark a Session as revoked so it cannot be refreshed again."
        request.state.endpoint = "auth"
        payload = decode_token(refresh_token.refresh_token, settings.secret_keys)
        session_id = payload["sid"]
        async with db_factory() as db:
            # Find this session in the database.
            session = await lookup_valid_session(db, session_id)
            if session is None:
                raise HTTPException(
                    HTTP_409_CONFLICT, detail=f"No session {session_id}"
                )
            session.revoked = True
            db.add(session)
            await db.commit()
        return Response(status_code=HTTP_204_NO_CONTENT)

    @router.delete("/session/revoke/{session_id}")
    async def revoke_session_by_id(
        session_id: str,  # from path parameter
        request: Request,
        principal: schemas.Principal | None = Depends(get_current_principal),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        "Mark a Session as revoked so it cannot be refreshed again."
        request.state.endpoint = "auth"
        # Find this session in the database.
        async with db_factory() as db:
            session = await lookup_valid_session(db, session_id)
            if session is None:
                raise HTTPException(404, detail=f"No session {session_id}")
            if principal.uuid != session.principal.uuid:
                # TODO Add a scope for doing this for other users.
                raise HTTPException(
                    HTTP_404_NOT_FOUND,
                    detail="Sessions does not exist or requester has insufficient permissions",
                )
            session.revoked = True
            db.add(session)
            await db.commit()
        return Response(status_code=HTTP_204_NO_CONTENT)

    async def slide_session(refresh_token, settings, db):
        try:
            payload = decode_token(refresh_token, settings.secret_keys)
        except ExpiredSignatureError:
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED,
                detail="Session has expired. Please re-authenticate.",
            )
        # Find this session in the database.
        session = await lookup_valid_session(db, payload["sid"])
        now = utcnow()
        # This token is *signed* so we know that the information came from us.
        # If the Session is forgotten or revoked or expired, do not allow refresh.
        if (
            (session is None)
            or session.revoked
            or (session.expiration_time.replace(tzinfo=UTC) < now)
        ):
            # Do not leak (to a potential attacker) whether this has been *revoked*
            # specifically. Give the same error as if it had expired.
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED,
                detail="Session has expired. Please re-authenticate.",
            )
        # Update Session info.
        session.time_last_refreshed = now
        # This increments in a way that avoids a race condition.
        session.refresh_count = orm.Session.refresh_count + 1
        # Update the database.
        db.add(session)
        await db.commit()
        # Provide enough information in the access token to reconstruct Principal
        # and its Identities sufficient for access policy enforcement without a
        # database hit.
        data = {
            "sub": session.principal.uuid.hex,
            "sub_typ": session.principal.type,  # Why is this str and not Enum?
            "scp": list(
                set().union(*[role.scopes for role in session.principal.roles])
            ),
            "state": session.state,
            "ids": [
                {"id": identity.id, "idp": identity.provider}
                for identity in session.principal.identities
            ],
        }
        access_token = create_access_token(
            data=data,
            expires_delta=settings.access_token_max_age,
            secret_key=settings.secret_keys[0],  # Use the *first* secret key to encode.
        )
        new_refresh_token = create_refresh_token(
            session_id=payload["sid"],
            expires_delta=settings.refresh_token_max_age,
            secret_key=settings.secret_keys[0],  # Use the *first* secret key to encode.
        )
        return {
            "access_token": access_token,
            "expires_in": settings.access_token_max_age.total_seconds(),
            "refresh_token": new_refresh_token,
            "refresh_token_expires_in": settings.refresh_token_max_age.total_seconds(),
            "token_type": "bearer",
        }

    @router.post(
        "/apikey",
        response_model=schemas.APIKeyWithSecret,
    )
    async def new_apikey(
        request: Request,
        apikey_params: schemas.APIKeyRequestParams,
        principal: schemas.Principal | None = Depends(get_current_principal),
        _=Security(check_scopes, scopes=["create:apikeys"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        """
        Generate an API for the currently-authenticated user or service.
        """
        # TODO Permit filtering the fields of the response.
        request.state.endpoint = "auth"
        if principal is None:
            return None
        # The principal from get_current_principal tells us everything that the
        # access_token carries around, but the database knows more than that.
        async with db_factory() as db:
            principal_orm = (
                await db.execute(
                    select(orm.Principal).filter(orm.Principal.uuid == principal.uuid)
                )
            ).scalar()
            apikey = await generate_apikey(db, principal_orm, apikey_params, request)
        return apikey

    @router.get("/apikey", response_model=schemas.APIKey)
    async def current_apikey_info(
        request: Request,
        api_key: str = Depends(get_api_key),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        """
        Give info about the API key used to authentication the current request.

        This provides a way to look up the API uuid, given the API secret.
        """
        # TODO Permit filtering the fields of the response.
        request.state.endpoint = "auth"
        if api_key is None:
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED,
                detail="No API key was provided with this request.",
            )
        try:
            secret = bytes.fromhex(api_key)
        except Exception:
            # Not valid hex, therefore not a valid API key
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Invalid API key"
            )
        async with db_factory() as db:
            api_key_orm = await lookup_valid_api_key(db, secret)
        if api_key_orm is None:
            raise HTTPException(
                status_code=HTTP_401_UNAUTHORIZED, detail="Invalid API key"
            )
        return json_or_msgpack(
            request, schemas.APIKey.from_orm(api_key_orm).model_dump()
        )

    @router.delete("/apikey")
    async def revoke_apikey(
        request: Request,
        first_eight: str,
        principal: schemas.Principal | None = Depends(get_current_principal),
        _=Security(check_scopes, scopes=["revoke:apikeys"]),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        """
        Revoke an API belonging to the currently-authenticated user or service."""
        # TODO Permit filtering the fields of the response.
        request.state.endpoint = "auth"
        if principal is None:
            return None
        async with db_factory() as db:
            api_key_orm = (
                await db.execute(
                    select(orm.APIKey).filter(orm.APIKey.first_eight == first_eight[:8])
                )
            ).scalar()
            if (api_key_orm is None) or (api_key_orm.principal.uuid != principal.uuid):
                raise HTTPException(
                    404,
                    f"The currently-authenticated {principal.type} has no such API key.",
                )
            await db.delete(api_key_orm)
            await db.commit()
        return Response(status_code=HTTP_204_NO_CONTENT)

    @router.get(
        "/whoami",
        response_model=schemas.Principal,
    )
    async def whoami(
        request: Request,
        principal: schemas.Principal | None = Depends(get_current_principal),
        db_factory: Callable[[], AsyncSession | None] = Depends(
            get_database_session_factory
        ),
    ):
        # TODO Permit filtering the fields of the response.
        request.state.endpoint = "auth"
        if principal is None:
            return json_or_msgpack(request, None)

        # The principal from get_current_principal tells us everything that the
        # access_token carries around, but the database knows more than that.
        async with db_factory() as db:
            principal_orm = (
                await db.execute(
                    select(orm.Principal)
                    .options(
                        selectinload(orm.Principal.identities),
                        selectinload(orm.Principal.roles),
                        selectinload(orm.Principal.api_keys),
                        selectinload(orm.Principal.sessions),
                    )
                    .filter(orm.Principal.uuid == principal.uuid)
                )
            ).scalar()
            if principal_orm is None:
                raise HTTPException(
                    status_code=HTTP_401_UNAUTHORIZED,
                    detail="Principal no longer exists.",
                )
            latest_activity = await latest_principal_activity(db, principal_orm)
        return json_or_msgpack(
            request,
            schemas.Principal.from_orm(principal_orm, latest_activity).model_dump(),
        )

    @router.post("/logout", include_in_schema=False, deprecated=True)
    async def logout(
        request: Request,
        response: Response,
    ):
        "Deprecated. See revoke_session: POST /session/revoke."
        request.state.endpoint = "auth"
        response.delete_cookie(API_KEY_COOKIE_NAME)
        return {}

    return router
