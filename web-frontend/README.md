# Tiled's Built-in Web Frontend

This is a generic, data-oriented web UI for Tiled. For real applications, we
encourage users to develop their own UIs tuned to their needs. This is just an
example of what is possible.

## Development workflow

Start a Tiled server on port 8000. For example, the demo server, which serves
example data with no login:

```
tiled serve demo
```

Then start the development server for the front-end:

```
cd web-frontend
npm install
npm run serve
```

The front-end will launch at `http://localhost:5173/ui/`. The development
server forwards API requests to `http://127.0.0.1:8000`; to use a Tiled server
somewhere else, set `VITE_API_TARGET`, for example
`VITE_API_TARGET=http://localhost:9000 npm run serve`.

## Packaging

The build hook in `hatch_build.py` builds the UI and copies the production
build into `share/tiled/ui`. The build will include this as _data_, included in
the distribution but placed outside the Python package.

## Generating TypeScript from OpenAPI

`src/openapi_schemas.ts` holds TypeScript types generated from the server's
OpenAPI specification. Do not edit it by hand. After changing the server's API,
regenerate it:

```
cd web-frontend
npm run generate-schema
```

No Tiled server needs to be running: the specification is generated from the
application itself, in a Python environment made by
[uv](https://docs.astral.sh/uv/) or [pixi](https://pixi.sh/). uv is used if it
is installed, otherwise pixi. To choose one, name it:

```
npm run generate-schema -- uv
npm run generate-schema -- pixi
```

(or set `TILED_SCHEMA_RUNNER=uv` or `TILED_SCHEMA_RUNNER=pixi`).

The TypeScript is printed by
[openapi-typescript](https://www.npmjs.com/package/openapi-typescript), pinned
in `scripts/codegen/package-lock.json`. It lives in its own package because it
needs TypeScript 5, while the UI uses TypeScript 7. It is installed the first
time the command runs.

CI fails if the committed file is out of date.
