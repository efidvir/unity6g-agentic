# The image of the fault proxy u6g-faultproxy. It also carries the TeraFlowSDN adapter, the source adapter of
# TeraFlowSDN's monitoring component and the lab checks of the controller path (deploy/lab/controller), of the
# publisher on the Data Continuum (deploy/lab/continuum) and of the monitoring component's source
# (deploy/lab/monitoring). Built from the repository's root:
#
#   docker build -f services/faultproxy/Dockerfile --build-arg REVISION=$(git rev-parse HEAD) \
#       -t u6g/faultproxy:$(git rev-parse --short=7 HEAD) .
#
# The third-party packages are those of uv.lock, with their hashes (requirements.lock, written by uv export);
# the platform's own packages come from the repository.
FROM python:3.12-slim

ARG REVISION=unknown
LABEL org.opencontainers.image.title="u6g-faultproxy" \
      org.opencontainers.image.source="https://github.com/efidvir/unity6g-agentic" \
      org.opencontainers.image.revision="${REVISION}"

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1

COPY services/faultproxy/requirements.lock /tmp/requirements.lock
RUN pip install --require-hashes --only-binary=:all: -r /tmp/requirements.lock

COPY runtime/python /src/runtime/python
COPY adapters/southbound /src/adapters/southbound
COPY adapters/sources /src/adapters/sources
COPY services/faultproxy /src/services/faultproxy
RUN pip install --no-deps /src/runtime/python /src/adapters/southbound /src/adapters/sources \
        /src/services/faultproxy \
    && rm -rf /src

COPY catalog/transport/binding/tfs-nbi/2.0.0.yaml /etc/u6g/catalog/transport/binding/tfs-nbi/2.0.0.yaml
COPY deploy/lab/controller/check.py /opt/u6g/check.py
COPY deploy/lab/continuum/stream_check.py /opt/u6g/continuum-check.py
COPY deploy/lab/monitoring/source_check.py /opt/u6g/source-check.py

RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin u6g
USER 10001
EXPOSE 8080 8081
ENTRYPOINT ["python", "-m", "u6g_faultproxy"]
