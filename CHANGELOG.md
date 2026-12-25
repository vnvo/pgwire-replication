# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

---

## [Unreleased]

---

## [0.6.0] - 2026-12-25

### Breaking changes
- `TlsConfig` is now `#[non_exhaustive]`: build it with `disabled()`, `require()`, `verify_ca()`, `verify_full()` and the `with_*` methods instead of a struct literal. New fields can then be added in a minor release.
- New `TlsConfig::ca_pem` field (see Added).

### Added
- **CA certificates as PEM text**: `TlsConfig::ca_pem` / `with_ca_pem()` take the trusted CA certificates as PEM bytes instead of a file, for roots the application already holds in memory (for example the system store merged with its own CA file). Before, without `ca_pem_path` the Mozilla roots were the only choice. Setting both `ca_pem_path` and `ca_pem` is a configuration error.

---

## [0.5.0] - 2026-10-19

### Breaking changes
- `PgWireError` is now `#[non_exhaustive]`: an exhaustive `match` needs a `_` arm.
- New `PgWireError::MessageTooLarge` variant. An oversized message now fails with it instead of `PgWireError::Protocol("backend message too large ...")`, so code that matched `Protocol` or its text for this case must match `MessageTooLarge` (or use `is_message_too_large()`). Refusing an oversized message is also terminal (see Changed).
- New `ReplicationConfig` fields and builders: `ack_lsn` / `with_ack_lsn`, `application_name` / `with_application_name`, `max_message_size` / `with_max_message_size`, `feedback_observer` / `with_feedback_observer`. `ReplicationConfig` is `#[non_exhaustive]`, so code using `new()` / `unix()` and the `with_*` builders compiles unchanged.
- New `ReplicationClient` APIs: `wait_started`, `connect_gated`, `simple_query`, `identify_system`, `timeline_history`, `start`, `feedback_pending_since`, `carry_feedback_pending`; new public types `FeedbackObserver`, `FeedbackSent`, `IdentifySystem`, `TimelineHistory`, `QueryRow`; `PgWireError::is_message_too_large()`; `MessageReader::with_max_message_size()`.
- Standby feedback timing changed: an acknowledged LSN is now sent within `status_interval`, also on an idle stream (see Changed).

### Added
- **Gated sessions**: `ReplicationClient::connect_gated` connects and authenticates, then waits before `START_REPLICATION`. On that one session, `simple_query` runs SQL or replication commands (a server error leaves the session usable), and `identify_system` / `timeline_history` parse `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY`. `start` then sends `START_REPLICATION`. What a consumer reads before the start describes the server the stream opens on, with no window for a failover in between. Dropping the client before `start` ends the session. Query results are bounded by `max_message_size` like the replication stream: a larger row is refused with `MessageTooLarge` and ends the session.
- **Startup `application_name`**: `ReplicationConfig::application_name` / `with_application_name()` set the name shown in `pg_stat_activity` and `pg_stat_replication`, so a consumer can tell its own walsender from other sessions. Unset, it stays `pgwire-replication`.
- **Start confirmation**: `ReplicationClient::wait_started` waits until the server has accepted `START_REPLICATION`, when the slot is held by the session, and returns the worker's error if it ended first. `connect` returns before that, since connecting, authentication and `START_REPLICATION` run in the background worker.
- **Initial acknowledged position**: `ReplicationConfig::ack_lsn` / `with_ack_lsn()` set the LSN reported as flushed and applied until the consumer calls `update_applied_lsn`. By default it is `start_lsn`, as before. A consumer that resumes reading from a position it has not made durable sets it to its durable position, so the slot's `confirmed_flush_lsn` never passes what it could recover from after a crash.
- **Configurable message size limit**: `ReplicationConfig::max_message_size` / `with_max_message_size()` bound the largest backend message payload the worker accepts, measured as the length field minus 4 (so the tag and length field are excluded). The payload buffer is sized from the length the server announces, so this caps the memory one message can take; a larger message is refused before any of it is buffered. `MessageReader::with_max_message_size()` exposes the same limit for direct use. Defaults to the existing 1 GiB `MAX_MESSAGE_SIZE`, so behavior is unchanged unless set, and can only lower the limit: a larger value is capped to `MAX_MESSAGE_SIZE`. It bounds exactly one backend-message payload allocation — not an entire transaction, the event channel or decoded-event buffers, total process memory, or aggregate memory across connections. A payload exactly at the limit occupies `max_message_size + 5` bytes on the wire.
- **`PgWireError::MessageTooLarge { payload_bytes, limit_bytes }`**: a refused message now reports both sizes as a typed variant instead of a formatted `Protocol` string, so a configured limit exceeded by a legitimate frame can be told apart from malformed framing without parsing error text. Non-transient, with an `is_message_too_large()` predicate alongside the existing ones.
- **Feedback observer**: `ReplicationConfig::with_feedback_observer` takes a `FeedbackObserver` callback, called after each successful standby status update that advanced the reported position, with `FeedbackSent::pending_for`: how long that position waited, from the oldest raise it is the first to report. Coalesced raises keep the oldest start; a failed write keeps it, and `ReplicationClient::feedback_pending_since` / `carry_feedback_pending` carry it into a replacement session. No clock is read without an observer, and only for raises that advance the position. Positions are not exposed.

### Changed
- **BREAKING**: `PgWireError` is now `#[non_exhaustive]`. Exhaustive `match` on it needs a `_` arm; future variants can then be added without another breaking release.
- **BREAKING**: refusing an oversized message is terminal. The refused payload is left on the wire rather than skipped, because it may carry WAL changes that must not be silently dropped — skipping it would let a direct `MessageReader` caller retry and continue with missing data. Every subsequent `read()` returns the same `MessageTooLarge`, so the reader and its connection must be discarded. The replication worker already ends the stream on the first error. A bogus length field therefore cannot make the reader consume an arbitrary number of bytes to resynchronize.
- **Change-driven standby feedback**: `update_applied_lsn` now wakes the worker, which sends the new applied LSN once `status_interval` has passed since its last standby status update, also on an idle stream. Previously an idle stream reported it only at the next `idle_wakeup_interval` wakeup, server message or keepalive reply request, so a consumer acknowledging after traffic stopped could hold WAL for that long. Updates coalesce into one status carrying the newest LSN; no wakeup is added while nothing new is pending, and `update_applied_lsn` stays a compare-and-swap plus one atomic load except for the first raise after the worker last looked. Keepalive replies, idle wakeup feedback and feedback under backpressure are unchanged.

### Fixed
- `ReplicationConfig::status_interval` documented a 1 second default; the default is 10 seconds. The README now describes change-driven feedback on an idle stream.
- The README and example headers told users to pass `--features examples`, which does not exist (cargo rejects it); examples run with plain `cargo run --example <name>`. The README now covers the 0.5 features, error handling and upgrading from 0.4.

### Notes
- No new runtime dependencies; MSRV stays 1.88. `loom` (under `cfg(pgwire_loom)`) and tokio's `test-util` are dev-only.
- CI runs a `loom` model of the progress signalling that `update_applied_lsn` and the worker share, and a test that the public types keep `Send`, `Sync`, `Unpin`, `UnwindSafe` and `RefUnwindSafe`.

---

## [0.4.1] - 2026-09-21

### Added
- **Startup `options` parameter**: `ReplicationConfig::options` / `with_options()` let callers set the startup `options` parameter on the replication connection, the same as `libpq`'s `options` connection parameter (or `PGOPTIONS`) on an ordinary connection. PostgreSQL honors `options` on replication connections too, so this is useful for pinning session GUCs (e.g. `DateStyle`, `IntervalStyle`) so that values decoded from the replication stream are rendered the same way as values read through a regular connection with the same GUCs pinned. Omitted from the startup message entirely when unset, so behavior is unchanged by default.

### Fixed
- Test-only clippy lint (byte-string literal) that landed after the `v0.4.0` tag and was therefore missing from the published 0.4.0 crate.

---

## [0.4.0] - 2026-07-14

### Added
- **Backpressure-safe standby feedback**: when the bounded event channel fills, the worker keeps sending standby-status/keepalive feedback every `status_interval` while it waits for capacity, instead of blocking silently. Previously a slow consumer could starve feedback until `wal_sender_timeout` fired, resetting the connection and forcing a full replay from `confirmed_flush` - a livelock under sustained load. Real backpressure still propagates via TCP flow control, and feedback reports only the applied LSN, so nothing is acknowledged before the consumer has durably processed it. (refs spiceai/spiceai#11616)
- **Replication metrics**: `ReplicationClient::metrics()` returns an `Arc<ReplicationMetrics>` with pull-based counters — events forwarded, feedback sent, keepalive replies, stall count and cumulative stall duration, and the last applied / server WAL-end LSNs. Reads never block the worker.
- **Multiple publications per slot**: a slot can now subscribe to several publications via the new `Publication` type. `new()` / `unix()` accept a single name (`"orders"`) or a collection (`["orders", "customers"]`, `Vec`, or any iterator). (#7 - thanks @reu)
- **Optional binary output**: `ReplicationConfig::binary` / `with_binary()` request `pgoutput` `binary 'true'`, so column values are sent in PostgreSQL's binary wire format (PostgreSQL 14+). Off by default; the library forwards `XLogData` payloads unchanged, so consumers must decode accordingly. (#8 - thanks @reu)

### Changed
- **BREAKING**: `ReplicationConfig.publication` is now `Publication` instead of `String`. Single-name call sites using `new()` / `unix()` or `"...".into()` are unaffected.
- **BREAKING**: `ReplicationConfig` is now `#[non_exhaustive]`. Construct it with `ReplicationConfig::new(...)` / `unix(...)` plus the `with_*` builder methods rather than a struct literal; future fields can then be added without another breaking release.

### Notes
- The feedback fix is a liveness/reliability improvement - it prevents a lagging consumer from collapsing into repeated resets. It does not change steady-state throughput.
- Test quality was hardened with `cargo-mutants`: added unit tests for the metrics counters, config/TLS predicates, and the `START_REPLICATION` handshake, and a test asserting feedback stays rate-limited under backpressure.

### Acknowledgements
- Thanks to the SpiceAI team for the detailed root-cause analysis in spiceai/spiceai#11616 and for validating the approach in spiceai/spiceai#11653.

---

## [0.3.2] - 2026-05-08

### Fixed
- **Cancellation-safe message reading** in `stream_loop` (issue #5)
  - The wait-phase `tokio::select!` previously raced `stop_rx.changed()` and `tokio::time::timeout` against `read_backend_message_into`, whose internal `read_exact` calls are not cancellation-safe. If the timeout fired while a backend message was mid-flight, partially-read header/payload bytes were dropped along with the cancelled future, leaving the next iteration to mis-parse the wire stream - typically surfacing as a bogus `payload_len` followed by a hang or `Protocol` error
  - New `MessageReader` externalizes partial-read state (header/payload counters, parsed tag/length) and uses one-shot `AsyncReadExt::read` so dropped futures never lose bytes; the next call resumes exactly where the previous one left off
  - `stream_loop` now owns a single `MessageReader` reused across drain and wait phases

### Notes
- `read_backend_message_into` is retained for non-`select!` callers (startup, auth, replication-start) and is now documented as **not cancellation-safe**

---

## [0.3.1] - 2026-03-28

### Improved
- **Drain-phase tight loop** in `stream_loop`: while the BufReader has buffered data, reads up to 256 messages without `select!`/timeout overhead, then falls back to the wait path only when the buffer is empty
  - Eliminates per-message tokio timer registration/deregistration during burst reads
- **Reusable read buffer** via `read_backend_message_into()`: reuses a `BytesMut` across messages instead of allocating a new `Vec` per WAL message
  - Reduces allocator pressure during high-throughput streaming

### Benchmarked
- Postgres CDC backlog drain: **37K -> 48K events/s (+32%)** in DeltaForge on Docker (direct connection, batch=4000, kafka linger.ms=0)

---

## [0.3.0] - 2026-03-27

### Changed
- **Breaking:** `PgWireError::Io` now wraps `Arc<std::io::Error>` instead of `String`
  - Consumers can match on `.kind()` (e.g. `ErrorKind::UnexpectedEof`, `ConnectionReset`) instead of brittle substring matching on error messages
  - `PgWireError` remains `Clone` via the `Arc` wrapper

### Improved
- Wrapped the replication stream in a 128KB `BufReader`, batching WAL messages into fewer `recv()` syscalls
  - Reduces syscall overhead significantly during backlog drain scenarios

### Removed
- Replaced `rustls-pemfile` dependency with `rustls-pki-types` PEM parsing (already in the dependency tree via `rustls`)
  - Resolves RUSTSEC-2025-0134 (unmaintained crate)

---

## [0.2.0] - 2026-02-08

### Added
- Support for `pg_logical_emit_message()` via new `ReplicationEvent::Message` variant
  - Messages are always enabled (`messages 'true'` in pgoutput protocol options); zero overhead when unused
  - Both transactional and non-transactional messages are supported
  - Events include `prefix` (application-defined string), `content` (raw bytes), `lsn`, and `transactional` flag
- Unix domain socket connections: set `host` to a socket directory path (e.g. `/var/run/postgresql`)
  - Follows libpq convention: any `host` starting with `/` is treated as a socket directory
  - Socket path is `{host}/.s.PGSQL.{port}`
  - `ReplicationConfig::unix()` convenience constructor
  - `ReplicationConfig::is_unix_socket()` and `ReplicationConfig::unix_socket_path()` helpers

### Changed
- `START_REPLICATION` now includes `messages 'true'` in pgoutput options (previously only `proto_version` and `publication_names`)

---

## [0.1.2] - 2025-01-17
### Fixed
- Corrected documentation on LSN monotonicity semantics (event LSNs are not monotonic across transactions; `(commit_lsn, event_lsn)` tuple provides total ordering)

---

## [0.1.1] - 2025-01-09

### Fixed
- `stop()` is now immediately responsive regardless of `idle_wakeup_interval`
  - Previously, the worker only checked the stop signal at the top of the stream loop, meaning `stop()` could take up to `idle_wakeup_interval` to take effect if blocked waiting for Postgres messages
  - Now uses `tokio::select!` to concurrently watch for stop signals while waiting, ensuring prompt shutdown

---

## [0.1.0] - 2025-12-31

### Added
- Initial release of `pgwire-replication`
- Tokio-based async PostgreSQL logical replication client
- PostgreSQL wire protocol (pgwire) implementation
- SCRAM-SHA-256 authentication (default)
- MD5 authentication (optional, feature-gated)
- TLS support via rustls with modes: disable, require, verify-ca, verify-full
- Mutual TLS (mTLS) client certificate support
- Explicit replication start via `start_lsn`
- Bounded replay via `stop_at_lsn`
- Periodic standby status updates (feedback)
- Keepalive handling with automatic replies
- Clean shutdown using `CopyDone`
- Integration tests using Docker (`testcontainers`)

### Notes
- pgoutput payloads are returned as opaque bytes (no parsing yet)
- Replay bounds use WAL positions observed during streaming

---

### Planned
- Commit-boundary LSN extraction from pgoutput
- Stronger replay guarantees based on commit end LSN
- Additional pgoutput message parsing helpers
- Fuzz testing for pgwire framing


[Unreleased]: https://github.com/vnvo/pgwire-replication/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/vnvo/pgwire-replication/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/vnvo/pgwire-replication/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/vnvo/pgwire-replication/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/vnvo/pgwire-replication/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/vnvo/pgwire-replication/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/vnvo/pgwire-replication/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/vnvo/pgwire-replication/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/vnvo/pgwire-replication/releases/tag/v0.2.0
[0.1.2]: https://github.com/vnvo/pgwire-replication/releases/tag/v0.1.2
[0.1.1]: https://github.com/vnvo/pgwire-replication/releases/tag/v0.1.1
[0.1.0]: https://github.com/vnvo/pgwire-replication/releases/tag/v0.1.0
