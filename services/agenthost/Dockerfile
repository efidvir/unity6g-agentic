# The image of the agent host u6g-agenthost (specification Section 15), which its chart runs
# (deploy/charts/u6g-agenthost). Built from the repository's root:
#
#   docker build -f services/agenthost/Dockerfile \
#       --build-arg REVISION=$(git rev-parse HEAD) -t u6g.local/agenthost:$(git rev-parse --short=7 HEAD) .
#
# The base image is pinned by its digest, the fault proxy's (services/faultproxy/Dockerfile);
# --build-arg BASE=python:3.12-slim@sha256:<digest> names a newer one. The third-party packages are those of
# uv.lock, with their hashes (requirements.lock, written by uv export). The platform's own packages come from
# the repository, built into wheels in the build stage by hatchling, with its hashes
# (build-requirements.lock), which stays in that stage. The catalog as code lies at /opt/u6g/catalog, for a
# configuration that reads it during development. The revision's argument and the labels come last, so an
# image of a new commit reuses the layers of the packages and downloads nothing. Where a site reaches Python's
# packages through an index of its own, --build-arg PIP_INDEX_URL=<its simple index> and, for an index over
# HTTP, --build-arg PIP_TRUSTED_HOST=<its host> name it; pip takes both from its environment, and without them it
# takes PyPI.
ARG BASE=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ${BASE} AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY services/agenthost/build-requirements.lock /tmp/build-requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/build-requirements.lock
COPY runtime/python /src/runtime/python
COPY adapters/idmo /src/adapters/idmo
COPY services/catalog /src/services/catalog
COPY services/agenthost /src/services/agenthost
RUN pip wheel --no-deps --no-build-isolation --wheel-dir /wheels /src/runtime/python /src/adapters/idmo \
        /src/services/catalog /src/services/agenthost

FROM ${BASE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY services/agenthost/requirements.lock /tmp/requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

COPY --from=build /wheels /tmp/wheels
RUN pip install --no-deps --no-index /tmp/wheels/*.whl && rm -rf /tmp/wheels

COPY catalog /opt/u6g/catalog

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin u6g
USER 10001
EXPOSE 8443 8080
ENTRYPOINT ["python", "-m", "u6g_agenthost"]
CMD ["run"]

ARG BASE
ARG REVISION=unknown
LABEL org.opencontainers.image.title="u6g-agenthost" \
      org.opencontainers.image.source="https://github.com/efidvir/unity6g-agentic" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.base.name="${BASE}"
