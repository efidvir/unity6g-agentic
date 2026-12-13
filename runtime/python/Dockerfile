# The image of the capability runtime in Python (specification Section 15; docs/design/runtime-process.md),
# which the agent host names in each runtime container it deploys (platform.runtimeImages.python). Built from the
# repository's root:
#
#   docker build -f runtime/python/Dockerfile \
#       --build-arg REVISION=$(git rev-parse HEAD) -t u6g.local/runtime:$(git rev-parse --short=7 HEAD) .
#
# The process runs python -m u6g (u6g.entrypoint): the pod's environment and the runtime configuration, the
# identity from the node's SPIRE agent, the adapters of the configuration's settings, the binding layer. The
# base image is pinned by its digest, the agent host's (services/agenthost/Dockerfile); --build-arg
# BASE=python:3.12-slim@sha256:<digest> names a newer one. The third-party packages are those of uv.lock, with
# their hashes (requirements.lock, written by uv export for the two packages of adapters, which take the
# runtime's). The platform's own packages, the runtime and its source and southbound adapters, come from the
# repository, built into wheels in the build stage by hatchling, with the hashes of the platform's lock of it
# (services/agenthost/build-requirements.lock), which stays in that stage. The revision's argument and the labels come last, so an image of a new commit
# reuses the layers of the packages and downloads nothing. Where a site reaches Python's packages through an
# index of its own, --build-arg PIP_INDEX_URL=<its simple index> and, for an index over HTTP, --build-arg
# PIP_TRUSTED_HOST=<its host> name it; pip takes both from its environment, and without them it takes PyPI.
ARG BASE=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ${BASE} AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY services/agenthost/build-requirements.lock /tmp/build-requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/build-requirements.lock
COPY runtime/python /src/runtime/python
COPY adapters/sources /src/adapters/sources
COPY adapters/southbound /src/adapters/southbound
RUN pip wheel --no-deps --no-build-isolation --wheel-dir /wheels /src/runtime/python /src/adapters/sources \
        /src/adapters/southbound

FROM ${BASE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY runtime/python/requirements.lock /tmp/requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

COPY --from=build /wheels /tmp/wheels
RUN pip install --no-deps --no-index /tmp/wheels/*.whl && rm -rf /tmp/wheels

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin u6g
USER 10001
EXPOSE 8443
ENTRYPOINT ["python", "-m", "u6g"]

ARG BASE
ARG REVISION=unknown
LABEL org.opencontainers.image.title="u6g-runtime" \
      org.opencontainers.image.source="https://github.com/efidvir/unity6g-agentic" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.base.name="${BASE}"
