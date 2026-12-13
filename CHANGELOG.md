# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Security

- `rkyv-codec` no longer pulls in a second libp2p stack through
  `libp2p-rkyv-codec`. Existing peers still use the same `THSP` v2 frames.

## [0.3.1] - 2026-11-19

### Added

- `remote-tcp`, `remote-quic` and `remote-mdns` features split the bootstrap
  swarm by transport. `remote-tcp` enables `remote::bootstrap()` and
  `bootstrap_on()` over TCP with noise and yamux; `remote-quic` adds QUIC and
  `remote-mdns` adds mDNS discovery. `remote-bootstrap` now means
  `remote-quic` + `remote-mdns` and builds the same swarm as before, so existing
  users need no change. Dropping mDNS removes libp2p-mdns and hickory-proto;
  dropping QUIC removes quinn, rustls, rcgen, libp2p-tls and about 40 other
  crates.

### Changed

- Bumped `piying`, `piying_macros` and `piying_actors` to 0.3.1.

### Fixed

- Bounded outbound remote requests. A sender that outpaces a stalled peer used
  to grow `remote::Behaviour`'s request map and libp2p's outbound queue without
  limit; requests past `Config::with_max_pending_requests` (default 4096) now
  fail at once with `RemoteSendError::MailboxFull`. A rejected request without
  a reply sender reports the peer it was addressed to. (Backported as 0.1.2.)
- A failed dial no longer fails every pending request to that peer. Only the
  requests libp2p actually dropped fail, through their `OutboundFailure`;
  requests waiting on another dial or in flight on an open connection stay
  pending and keep their replies.
- The local remote-actor registry is now guarded by a synchronous lock. A fair
  async mutex shared by every tokio runtime in the process could hand the lock
  to a waiter whose runtime thread was blocked, leaving every other runtime
  (including actor teardown) waiting forever.

## [0.3.0] - 2026-11-01

### Breaking

- The `remote` feature is now messaging-only: request-response messaging,
  `remote::Behaviour`, `SwarmSender`, `RemoteActorRef::for_peer_with_sender`,
  `#[remote_message]` and `#[derive(RemoteActor)]`. Kademlia, mDNS, TCP, QUIC,
  noise, yamux and `hickory-proto` are no longer pulled in by `remote`.
- The previous `remote` feature is now `remote-bootstrap`; replace `remote` with
  `remote-bootstrap` to keep the old behaviour.
- New `remote-registry` feature (implies `remote`) enables the Kademlia name
  registry: `remote::registry`, `remote::unregister`, `RemoteActorRef::lookup`
  and `lookup_all`, `remote::Event::Registry`, the `registry` field of
  `remote::Behaviour`, and the kad `RegistryError` variants.
- New `remote-bootstrap` feature (implies `remote-registry`) enables
  `remote::bootstrap()` and `remote::bootstrap_on()`.
- With `remote` alone, `ActorRef::register` and `ActorRef::lookup` are the
  synchronous in-process registry versions; they become async network calls once
  `remote-registry` is enabled.
- Bumped `piying`, `piying_macros` and `piying_actors` to 0.3.0.

### Security

- Update locked Rustls to 0.23.46 to resolve `RUSTSEC-2026-0346` through
  `RUSTSEC-2026-0349` without audit exceptions.

## [0.2.0] - 2026-10-01

### Changed

- `ActorPool` dispatch now returns worker send failures through
  `WorkerReply::Error = SendError<M, R::Error>`. Callers matching pool failures
  must handle the nested `SendError`.
- Graceful stop rejects new messages with `SendError::ActorNotRunning` once its
  stop signal is queued, and `is_alive()` becomes false while the existing
  backlog drains. Cancelling while a bounded mailbox waits for capacity leaves
  the actor usable.
- `ActorRef::wait_for_shutdown()` now waits for lifecycle cleanup to finish.
- Migrated CI and crate publishing to GitHub Actions and refreshed the
  Simit-managed project setup with Simit 0.19.0.
- Upgraded the remote networking API to libp2p 0.57.0, retaining Rust 1.88 as the
  minimum supported version. Consumers composing libp2p behaviours must use the
  matching libp2p version; custom codecs now use native async methods.
- Boxed `registry::Event::RoutingUpdated::addresses` to keep the larger libp2p
  address collection from inflating every remote event. Dereference the field
  when moving it into code that expects an owned `kad::Addresses`.
- Refreshed compatible locked dependencies, including security fixes in rkyv,
  QUIC/TLS, HTTP/2, and crossbeam.
- Include the existing MIT and Apache-2.0 license texts in every crate archive
  and align the release trust root with the configured maintainer signing key.

### Security

- Resolved `RUSTSEC-2026-0118` and `RUSTSEC-2026-0119` by upgrading the mDNS/DNS
  dependency chain to Hickory 0.26.3. The manifest enforces the `hickory-proto`
  version floor for downstream remote-feature consumers as well as the
  checked-in lockfile.
- Removed the temporary local audit exceptions. Commit hooks and release gates
  now run plain `cargo audit`.

### Fixed

- Capture `on_start` and `on_stop` panics during future construction as well as
  polling, publishing readable lifecycle results to strong and weak actor
  handles instead of leaving waiters blocked.
- Bind coordinated publication's signed tag to the immutable workflow event
  commit, rejecting moved tags before release gates and publication.
- Check the minimal library feature sets without dev-dependency feature
  unification masking missing feature guards.
- Preserve worker handler and send errors without panicking during pool reply
  downcasting.
- Correct rejected enqueue and forwarding requests, retaining the forwarded
  message and usable reply sender on failure.
- Honor mailbox front buffers in asynchronous batch receives and length
  reporting, and correct batch metrics indexing for empty and prefilled buffers.

## [0.1.1] - 2026-06-27

### Fixed

- Made `serde-codec` and `rkyv-codec` features compatible under `--all-features`
  by giving rkyv priority when both are enabled. Serde's blanket impls and
  default-codec constructors are gated on `serde-codec` without `rkyv-codec`.

## [0.1.0] - 2026-06-27

### Added

- `MailboxReceiver::push_front()` for re-inserting pending signals ahead of the
  channel, enabling message preservation across actor restarts.

### Changed

- Forked from [Kameo](https://github.com/tqwewe/kameo) (upstream 0.21.0).
- Renamed crate from thespis to piying across all source files, manifests, and
  documentation.
- Updated CI workflows, Woodpecker config, and justfile to reference the new
  crate names (piying, piying_actors, piying_macros).
- Removed direct `libp2p-identity` dependency; re-exported through `libp2p`.
- Implemented `Error::source()` for `SendError` to return the inner handler
  error, enabling downcasting and better error reporting.
- Version reset to 0.1.0 for first crates.io release.

### Fixed

- Typo in `pubsub.rs` doc comment ("bessage" → "message").
- Typo in `trait_def.rs` doc comment ("unwraped" → "unwrapped").

[Unreleased]: https://github.com/caniko/piying-rs/compare/0.3.1...HEAD
[0.3.1]: https://github.com/caniko/piying-rs/compare/0.3.0...0.3.1
[0.3.0]: https://github.com/caniko/piying-rs/compare/0.2.0...0.3.0
[0.2.0]: https://github.com/caniko/piying-rs/compare/0.1.1...0.2.0
[0.1.1]: https://github.com/caniko/piying-rs/releases/tag/0.1.1
[0.1.0]: https://github.com/caniko/piying-rs/releases/tag/0.1.0
