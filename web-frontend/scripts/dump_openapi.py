"""
Write Tiled's OpenAPI specification as JSON to the path given as the only
argument, or to stdout if there is none.

The specification is generated from the application itself, so no server
needs to be running. The app is configured so that every optional router is
included: an example authentication provider for the authentication routes,
an in-memory catalog for the graph (/api/graphql) routes, and a webhooks
section for the /api/v1/webhooks routes.

Used by ``npm run generate-schema`` (``scripts/generate-schema.mjs``) to
regenerate ``src/openapi_schemas.ts``.
"""

import json
import sys
import tempfile

from tiled.catalog import in_memory
from tiled.config import Authentication, AuthenticationProviderSpec, WebhooksConfig
from tiled.server.app import build_app


def main() -> None:
    authentication = Authentication(
        providers=[
            AuthenticationProviderSpec(
                provider="example",
                authenticator="tiled.authenticators:DictionaryAuthenticator",
                args={"users_to_passwords": {}},
            )
        ],
        secret_keys=["unused"],
    )
    with tempfile.TemporaryDirectory() as storage:
        # A catalog-backed tree enables the graph routes.
        tree = in_memory(writable_storage=storage)
        app = build_app(
            tree,
            authentication=authentication,
            server_settings={"webhooks": WebhooksConfig()},
        )
        spec = app.openapi()
    # The version changes on every commit; leave it out so that the generated
    # TypeScript only changes when the API does.
    spec["info"]["version"] = "unversioned"
    text = json.dumps(spec, indent=2, sort_keys=True) + "\n"
    if len(sys.argv) > 1:
        with open(sys.argv[1], "w", encoding="utf-8") as file:
            file.write(text)
    else:
        sys.stdout.write(text)


if __name__ == "__main__":
    main()
