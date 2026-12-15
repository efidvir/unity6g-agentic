# The image of the framework's process in an AI/ML domain u6g-aiml (specification Sections 16.1, 16.2 and
# 16.4), which its chart runs (deploy/charts/u6g-aiml). Built from the repository's root:
#
#   docker build -f services/aiml/Dockerfile \
#       --build-arg REVISION=$(git rev-parse HEAD) -t u6g.local/aiml:$(git rev-parse --short=7 HEAD) .
#
# The base image is pinned by its digest, the agent host's (services/agenthost/Dockerfile);
# --build-arg BASE=python:3.12-slim@sha256:<digest> names a newer one. The third-party packages are those of
# uv.lock, with their hashes (requirements.lock, written by uv export). The platform's own packages come from
# the repository, built into wheels in the build stage by hatchling, with the platform's lock of its build
# backend (services/agenthost/build-requirements.lock), which stays in that stage. The catalog as code lies at
# /opt/u6g/catalog, for a configuration that reads it during development. The revision's argument and the
# labels come last, so an image of a new commit reuses the layers of the packages and downloads nothing. Where a
# site reaches Python's packages through an index of its own, --build-arg PIP_INDEX_URL=<its simple index> and,
# for an index over HTTP, --build-arg PIP_TRUSTED_HOST=<its host> name it; pip takes both from its environment,
# and without them it takes PyPI.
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
COPY cli /src/cli
COPY services/mediator /src/services/mediator
COPY services/registry /src/services/registry
COPY services/admission /src/services/admission
COPY services/eval /src/services/eval
COPY services/aiml /src/services/aiml
RUN pip wheel --no-deps --no-build-isolation --wheel-dir /wheels /src/runtime/python /src/adapters/idmo \
        /src/services/catalog /src/cli /src/services/mediator /src/services/registry /src/services/admission \
        /src/services/eval /src/services/aiml

FROM ${BASE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY services/aiml/requirements.lock /tmp/requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

COPY --from=build /wheels /tmp/wheels
RUN pip install --no-deps --no-index /tmp/wheels/*.whl && rm -rf /tmp/wheels

COPY catalog /opt/u6g/catalog

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin u6g
USER 10001
EXPOSE 8080 6566 6572
ENTRYPOINT ["python", "-m", "u6g_aiml"]
CMD ["run", "--config", "/etc/u6g/aiml.yaml"]

ARG BASE
ARG REVISION=unknown
LABEL org.opencontainers.image.title="u6g-aiml" \
      org.opencontainers.image.source="https://github.com/efidvir/unity6g-agentic" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.base.name="${BASE}"
