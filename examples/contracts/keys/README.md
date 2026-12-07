# The example trust store

`publishers.json` is the trust store of the examples: the publishers of the trust domain `unity6g.example` and
each publisher's keys, each a JWK of kty OKP and crv Ed25519 under its kid, as the trust domain's key registry
holds them. A key verifies the descriptors of its own publisher, `identity.publisher.org` ([FW] 3.5.16).
`u6g descriptor verify` and `u6g descriptor lint --trust` check the reference descriptor's signature against it
(`docs/design/descriptor-toolchain.md`).

The key `example-publisher` of the publisher `example` was made for the reference descriptor with
`u6g descriptor keygen`, and its private part is kept nowhere. A change to the descriptor is signed with a new
key, whose public part replaces this one:

```text
u6g descriptor keygen --kid example-publisher --out <a file outside the repository>
u6g descriptor sign examples/contracts/descriptor/link-assurance.yaml --key <that file>
```

The runtime configurations of `examples/contracts/runtime` pin the descriptor's content hash as its digest.

A publisher of the lab keeps its key in OpenBao's transit engine: `u6g publisher create <org> --trust-domain
<domain> --trust <trust store>` makes the key `<org>-publisher`, its policy and the publisher's entity, and
writes the key into the trust store; `u6g descriptor sign --key openbao://transit/keys/<org>-publisher` signs
with it.
