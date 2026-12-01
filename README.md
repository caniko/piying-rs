# Piying

<!-- simit:badges:start -->

[![CI](https://img.shields.io/badge/CI-managed-2088ff)](.github/workflows/ci.yaml) [![Nix](https://img.shields.io/badge/Nix-managed-5277c3)](flake.nix) [![crates.io](https://img.shields.io/badge/crates.io-publishable-f46623)](https://crates.io/crates/piying)

<!-- simit:badges:end -->

Fault-tolerant async actors built on Tokio.

**Piying** is a fork of [Kameo](https://github.com/tqwewe/kameo) by [tqwewe](https://github.com/tqwewe).

## Why fork?

- **Larger production scope** — Piying adds codec flexibility and extends upstream's networking and error handling for real-time networked games and other latency-sensitive distributed systems.
- **AI-generated code welcome** — unlike upstream, Piying accepts AI-generated contributions.

## Key differences from upstream

- Pluggable codec system (rkyv, serde, or custom) — decoupled from the core actor framework
- `PiyingRkyvCodec` for high-performance binary serialization via rkyv
- Networking and swarm improvements for production P2P use

## Installation

Add Piying to your Cargo dependencies:

```toml
[dependencies]
piying = "0.3"
```

Default features enable actor macros and tracing. Optional remote networking
features build on one another and require `serde-codec` or `rkyv-codec`:

- `remote`: messaging core (request-response, `remote::Behaviour`, `#[remote_message]`).
  Bring your own libp2p swarm. No Kademlia, mDNS or transports are compiled in.
- `remote-registry`: adds Kademlia name `register`/`lookup` across the network.
- `remote-tcp`: adds `remote::bootstrap()`/`bootstrap_on()` over TCP; implies `remote-registry`.
- `remote-quic`: adds the QUIC transport to the bootstrap swarm; implies `remote-tcp`.
- `remote-mdns`: adds mDNS local-network discovery to the bootstrap swarm; implies `remote-tcp`.
- `remote-bootstrap`: `remote-quic` + `remote-mdns`, the full bootstrap swarm.

See the [API documentation](https://docs.rs/piying) for actor and messaging examples.

## Choosing bootstrap transports (0.3.1)

`remote-bootstrap` still builds the TCP + QUIC + mDNS swarm. If you don't use
multicast discovery, choose `remote-quic` or `remote-tcp` instead of
`remote-bootstrap` to drop libp2p-mdns and hickory-proto. Without `remote-mdns`,
`bootstrap()` discovers no peers on its own; dial them or look them up through
the registry.

## Migrating to 0.3.0

`remote` is now messaging-only. Replace `remote` with `remote-bootstrap` to keep the
previous behaviour, or `remote-registry` if you build your own swarm but still use
Kademlia name lookup. Without `remote-registry`, `ActorRef::register` and
`ActorRef::lookup` are the synchronous in-process versions.

## Migrating to 0.2.0

`ActorPool` worker errors now preserve the full `SendError<M, R::Error>`, not
just the handler error. Callers matching a pool's handler failure must match
that nested send-error type.

Piying 0.2.0 requires libp2p 0.57.0 for consumers that compose Piying's
network behaviours or exchange libp2p types with Piying. Custom request-response
codecs implement libp2p's native async methods without `#[async_trait]`. The
minimum Rust version remains 1.88.0.

`registry::Event::RoutingUpdated::addresses` is now `Box<kad::Addresses>` so
the larger upstream collection doesn't inflate every remote event. Dereference
to borrow it, or, if you own the box, use `*addresses` to move out an owned
`kad::Addresses`.

The `remote-mdns` feature (and so `remote-bootstrap`) requires `hickory-proto` 0.26.3 or later in the 0.26 series to
resolve `RUSTSEC-2026-0118` and `RUSTSEC-2026-0119`. The existing rkyv framing helpers
remain supplied by `libp2p-rkyv-codec 0.3`; Piying implements the libp2p 0.57
codec itself. Remote protocol identifiers and the `THSP` version-2 rkyv framing
remain unchanged.

## Upstream features (inherited)

- Lightweight async actors on Tokio
- Fault tolerance with supervision strategies
- Flexible messaging (bounded/unbounded channels, backpressure)
- Local and distributed communication via libp2p
- Panic safety and actor isolation
- Type-safe message interfaces

## Development

Run `nix develop` for the pinned Rust tools, Just, and Simit 0.21.0
(substituted from the public canix Attic cache). Then:

```sh
just ci
simit init ci --check --diff
```

GitHub Actions checks the full workspace with all features and without default
features, including at the declared minimum Rust version. The `minimal-library`
gate checks Piying's library twice, with no features and with macros only.
Library-only checks keep dev-dependencies from re-enabling defaults. The
required `feature-matrix` gate runs `just ci` to lint and test serde/rkyv
separately, test minimal features, and build with `tokio_unstable`. The
`packaging` gate checks workspace package contents and verifies the macros
crate archive. Both gates also run before crate publishing.

Publishing requires the GitHub repository secret `CRATES_IO_API_TOKEN` and a
signed version tag trusted by `keys/maintainers.gpg`. The workflow publishes
`piying_macros`, then `piying`, then `piying_actors`.
The signed tag must resolve to the immutable workflow event commit; a moved tag
fails validation before any release gates or publication run.

## License

Like the original Piying project, Piying offers a choice of two licenses:

- MIT License ([LICENSE-MIT](LICENSE-MIT) or <http://opensource.org/licenses/MIT>)
- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <http://www.apache.org/licenses/LICENSE-2.0>)
