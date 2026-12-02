# The example trust store

`publishers.json` is the trust store of the examples: the publishers' keys of the trust domain
`unity6g.example`, each a JWK of kty OKP and crv Ed25519 under its kid. `u6g descriptor verify` and
`u6g descriptor lint --trust` check the reference descriptor's signature against it
(`docs/design/descriptor-toolchain.md`).

The key `example-publisher` was made for the reference descriptor with `u6g descriptor keygen`, and its private
part is kept nowhere. A change to the descriptor is signed with a new key, whose public part replaces this one:

```text
u6g descriptor keygen --kid example-publisher --out <a file outside the repository>
u6g descriptor sign examples/contracts/descriptor/link-assurance.yaml --key <that file>
```

The runtime configurations of `examples/contracts/runtime` pin the descriptor's content hash as its digest.
