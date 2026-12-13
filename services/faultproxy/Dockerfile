# The image of the fault proxy u6g-faultproxy. It also carries the TeraFlowSDN adapter, the source adapter of
# TeraFlowSDN's monitoring component and the lab checks of the controller path (deploy/lab/controller), of the
# publisher on the Data Continuum (deploy/lab/continuum) and of the monitoring component's source
# (deploy/lab/monitoring). Built from the repository's root:
#
#   docker build -f services/faultproxy/Dockerfile \
#       --build-arg REVISION=$(git rev-parse HEAD) -t u6g.local/faultproxy:$(git rev-parse --short=7 HEAD) .
#
# The base image is pinned by its digest: the index of python:3.12-slim that Docker Hub listed on 2026-12-07,
# which the lab's image of cb57e41 was built on. --build-arg BASE=python:3.12-slim@sha256:<digest> names a newer
# one, the digest that `docker inspect --format '{{index .RepoDigests 0}}' python:3.12-slim` prints once it is
# pulled. The third-party packages are those of uv.lock, with their hashes
# (requirements.lock, written by uv export). The platform's own packages come from the repository, built into
# wheels in the build stage by hatchling and its dependencies, with their hashes (build-requirements.lock), which
# stay in that stage. The revision's argument and the labels come last, so an image of a new commit reuses the
# layers of the packages and downloads nothing. Where a site reaches Python's packages through an index of its own,
# --build-arg PIP_INDEX_URL=<its simple index> and, for an index over HTTP, --build-arg PIP_TRUSTED_HOST=<its host>
# name it; pip takes both from its environment, and without them it takes PyPI.
ARG BASE=python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016

FROM ${BASE} AS build
ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY services/faultproxy/build-requirements.lock /tmp/build-requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/build-requirements.lock
COPY runtime/python /src/runtime/python
COPY adapters/southbound /src/adapters/southbound
COPY adapters/sources /src/adapters/sources
COPY services/faultproxy /src/services/faultproxy
RUN pip wheel --no-deps --no-build-isolation --wheel-dir /wheels /src/runtime/python /src/adapters/southbound \
        /src/adapters/sources /src/services/faultproxy

FROM ${BASE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY services/faultproxy/requirements.lock /tmp/requirements.lock
ARG PIP_INDEX_URL
ARG PIP_TRUSTED_HOST
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

COPY --from=build /wheels /tmp/wheels
RUN pip install --no-deps --no-index /tmp/wheels/*.whl && rm -rf /tmp/wheels

COPY catalog/transport/binding/tfs-nbi/2.0.0.yaml /etc/u6g/catalog/transport/binding/tfs-nbi/2.0.0.yaml
COPY deploy/lab/controller/check.py /opt/u6g/check.py
COPY deploy/lab/continuum/stream_check.py /opt/u6g/continuum-check.py
COPY deploy/lab/monitoring/source_check.py /opt/u6g/source-check.py

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin u6g
USER 10001
EXPOSE 8080 8081
ENTRYPOINT ["python", "-m", "u6g_faultproxy"]

ARG BASE
ARG REVISION=unknown
LABEL org.opencontainers.image.title="u6g-faultproxy" \
      org.opencontainers.image.source="https://github.com/efidvir/unity6g-agentic" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.base.name="${BASE}"
