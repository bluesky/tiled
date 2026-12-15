# syntax=docker/dockerfile:1.9
ARG PYTHON_VERSION=3.14
ARG UV_VERSION=0.13.6

# `COPY --from` cannot expand a variable in an image ref
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv_bin

# The built UI is static files, the same on every platform, so build it on the
# builder's own platform rather than under emulation for each target platform.
FROM --platform=$BUILDPLATFORM docker.io/node:26.13.0-alpine AS web_frontend_build
WORKDIR /src
# Install deps from the lockfile alone so editing UI source does not re-run npm.
COPY web-frontend/package.json web-frontend/package-lock.json ./
# The cache mount keeps npm's download cache between builds on the same
# builder, so a changed lockfile re-downloads only what changed.
RUN --mount=type=cache,target=/root/.npm \
    set -ex && npm ci
COPY web-frontend .
RUN set -ex && npm run build

##########################################################################

# This stage doubles as setting up for the build and as the devcontainer
FROM docker.io/python:${PYTHON_VERSION} AS developer
ARG PYTHON_VERSION=3.14

# Ensure apt-get doesn't open a menu on you.
ENV DEBIAN_FRONTEND=noninteractive

# Ensure logs and error messages do not get stuck in a buffer.
ENV PYTHONUNBUFFERED=1

RUN set -ex && \
apt-get update -qy && \
apt-get install -qyy \
    -o APT::Install-Recommends=false \
    -o APT::Install-Suggests=false \
    build-essential \
    ca-certificates \
    gcc

COPY --from=uv_bin /uv /usr/local/bin/uv

# - Silence uv complaining about not being able to use hard links,
# - tell uv to byte-compile packages for faster application startups,
# - prevent uv from accidentally downloading isolated Python builds,
# - pick a Python (use `/usr/bin/python3.14` on uv 0.5.0 and later),
# - and finally declare `/app` as the target for `uv sync`.
# - Skip building the UI here because we already did it in the stage
#   above using a node container.
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=python${PYTHON_VERSION} \
    UV_PROJECT_ENVIRONMENT=/app \
    TILED_BUILD_SKIP_UI=1

# Using a subdirectory as the workdir allows mounting source of
# dependencies into the devcontainer when they are sibling
# directories to the local checkout
WORKDIR /workspaces/tiled

# Synchronize DEPENDENCIES without the application itself.
# This layer is cached until the build changes: changes to the
# application will run require rerunning this step.
RUN mkdir src
COPY pyproject.toml hatch_build.py README.md src
# The cache mount keeps uv's cache between builds on the same builder;
# UV_LINK_MODE=copy above lets uv install from a separate mount.
RUN --mount=type=cache,target=/root/.cache/uv \
    set -ex && \
    uv sync \
        --project src \
        --extra server \
        --no-dev \
        --no-install-project

# Tiled version changes on every commit, put it here where it is needed
ARG TILED_VERSION=0.0.0
ENV SETUPTOOLS_SCM_PRETEND_VERSION=${TILED_VERSION}

# Now install the rest from `./src`: The APPLICATION w/o dependencies.
# `./src` will NOT be copied into the runtime container.
COPY tiled src/tiled

##########################################################################

FROM developer AS app_build
RUN --mount=type=cache,target=/root/.cache/uv \
    set -ex && \
    uv sync \
        --project src \
        --extra server \
        # Add httpie as a developer convenience.
        # --with httpie \
        --no-dev \
        --no-editable

##########################################################################

FROM docker.io/python:${PYTHON_VERSION}-slim AS app_runtime
ARG PYTHON_VERSION=3.14
ARG APP_UID=999

# Add the application virtualenv to search path.
ENV PATH=/app/bin:$PATH

# Don't run your app as root.
RUN set -ex && \
groupadd -r app && \
useradd -r -u ${APP_UID} -d /app -g app -N app

# See <https://hynek.me/articles/docker-signals/>.
STOPSIGNAL SIGINT

RUN mkdir -p /deploy/config
RUN mkdir -p /storage && chown -R app:app /storage
COPY ./example_configs/config_for_containerfile.yml /deploy/config
ENV TILED_CONFIG=/deploy/config

# Copy the pre-built `/app` directory to the runtime container
# and change the ownership to user app and group app in one step.
COPY --from=app_build --chown=app:app /app /app
COPY --from=web_frontend_build --chown=app:app /src/dist /app/share/tiled/ui
COPY share/tiled/static /app/share/tiled/static
COPY share/tiled/templates /app/share/tiled/templates
# See tiled.utils.SHARE_TILED_PATH
RUN touch /app/share/tiled/.identifying_file_72628d5f953b4229b58c9f1f8f6a9a09

USER app
WORKDIR /app

# Smoke test that the application can, in fact, be imported.
RUN set -ex && \
python -V && \
python -Im site && \
python -Ic 'import tiled'

EXPOSE 8000

CMD ["tiled", "serve", "config", "--host", "0.0.0.0", "--port", "8000", "--scalable"]
