# SPIRE's entry service

The definition of SPIRE's entry service and the type files it imports, as the SPIFFE project publishes them in
<https://github.com/spiffe/spire-api-sdk> at commit 29f79946284b074f6460886fdce2687d64014cb2, under the Apache
License 2.0 (`LICENSE`, the repository's own):

| file here | in spire-api-sdk | bytes | SHA-256 as published |
| --- | --- | --- | --- |
| `api/server/entry/v1/entry.proto` | `proto/spire/api/server/entry/v1/entry.proto` | 9,094 | b81ec010b4c16ca98d7bf0e865dfc045f224aa44bc16c877a0cbfe568cbdbac9 |
| `api/types/entry.proto` | `proto/spire/api/types/entry.proto` | 5,108 | 77ba417ce9d6a951138649a4d5a7acfe647b66499253de4db8e05c4cd20f1d24 |
| `api/types/federateswith.proto` | `proto/spire/api/types/federateswith.proto` | 2,605 | acef79c0cd97e6166a661653b830d3c6471c0c93ad88c8ed0fa46932ad781ea4 |
| `api/types/selector.proto` | `proto/spire/api/types/selector.proto` | 2,443 | 2b25eaaad82ffcf68a2d6a16b0be8bfa48ed301d2bcc7c66dfd2eb1b85cd4b6d |
| `api/types/spiffeid.proto` | `proto/spire/api/types/spiffeid.proto` | 556 | 6b8e785190c2b50561bd235804aa0a79c4f402a497f4bd1db6ff2894545c79dd |
| `api/types/status.proto` | `proto/spire/api/types/status.proto` | 806 | 5f5ddddffc9b92046f755dd9d2711c16660bd22ed20f0af514135bcf559dd118 |
| `LICENSE` | `LICENSE` | 11,348 | fb104669bb2e07fb3afcb7c023bc34e39f9b6e417051e720ce8991edecdb503e |

One change: each import of `spire/api/...` names the file under `u6g/vendor/spire/api/...`, so that the files
compile from the repository's proto root beside the platform's own; seven import lines, in `entry.proto` and
`types/entry.proto`. The packages, the messages and the service are SPIRE's, so the calls are those SPIRE's
server serves (`/spire.api.server.entry.v1.Entry/BatchCreateEntry`). The Python modules land as
`u6g.vendor.spire.api.server.entry.v1.entry_pb2` and `entry_pb2_grpc`, and the types under
`u6g.vendor.spire.api.types`; buf leaves the vendor tree out of its lint and its breaking-change rules
(`buf.yaml`).

The agent host creates and deletes the runtimes' registration entries through it
(`services/agenthost/u6g_agenthost/spire.py`).
