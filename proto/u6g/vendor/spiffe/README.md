# SPIFFE's Workload API

`workload.proto` is the definition of the SPIFFE Workload API as the SPIFFE project publishes it, unchanged:
<https://github.com/spiffe/go-spiffe>, `proto/spiffe/workload/workload.proto`, at commit
fbf0c04cba7f713b2759eaa6af4e96e76a691c89 (2026-12-07), 8,546 bytes, under the Apache License 2.0 (`LICENSE`, the
repository's own). Its service has no package, as the SPIRE agent serves it (`/SpiffeWorkloadAPI/FetchX509SVID`),
so the file keeps none; its Python modules land as `u6g.vendor.spiffe.workload_pb2` and `workload_pb2_grpc`,
and buf leaves it out of its lint and its breaking-change rules (buf.yaml).

The runtime's identity (`u6g.identity`) calls it on the node's agent at `SPIFFE_ENDPOINT_SOCKET`.
