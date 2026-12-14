# Design decisions

Decisions that shape the public API and the safety model of this crate. Each entry says
what was decided, why, and the implementation status. Phase 2 verification has passed and
user sign-off is pending; coverage does not prove the absence of defects.

## 1. Awaiting Flux operations from async runtimes

**Status:** Implemented for Phase 2: local Tokio and Smol drivers, lifecycle, shutdown tokens,
and handler APIs. Verification passed; sign-off is pending and deferred issues remain tracked.

### Decision

Flux operations are driven by a local task on one owner thread. That task owns the Flux
handle and reactor and is the only thread that touches Flux objects. The caller supplies the
runtime and its resources when constructing the driver; the driver does not create an
implicit runtime.

- `AsyncFluxFuture` remains local and `!Send`; it continues to yield the actual
  `OwnedFluxFuture`. This preserves Flux-future operations such as reset and streaming rather
  than replacing their result with an extracted value.
- The local future and all Flux values stay on the owner thread. The driver may offload
  independently owned, `Send` Rust data to a worker pool; it must not move Flux objects there.
- Tokio accepts either a current-thread or multi-thread runtime. Blocking handlers are only
  available with a multi-thread runtime; registration returns an error with current-thread
  Tokio. Smol does not provide a blocking scheduler, so its blocking handler registration
  methods always return an error.
- The local Smol driver does not create worker threads. Handler workers run cooperatively on
  its local executor by default. An optional, caller-supplied `Arc<smol::Executor<'static>>`
  may run `Send` worker futures; the caller must drive that executor independently. This is
  not an internal thread pool or blocking scheduler. User use of Smol facilities such as
  `Async`, `Timer`, or the global executor may independently start helper threads.
- Existing reactor tick/wakeup behavior is the baseline for driving the local task and reactor.
  Preserve that approach unless implementation evidence requires changing it.

### Why this is not free

The C library has no thread safety: reference counts are plain integers, and handles,
reactors and futures refer to one another. Therefore thread-pool work must only receive
independently owned `Send` Rust data. Flux objects and the local future stay on the owner
thread; async integration does not make those objects `Send`.

### Consequences and implementation status

1. **Keep Flux futures local.** `AsyncFluxFuture` is `!Send` and resolves to an
   `OwnedFluxFuture` on the owner thread. Do not replace that value with extracted data:
   callers need the actual future for reset and streaming. Async wrappers that expose Flux
   values follow the same local/thread-affine rule.
2. **Keep all Flux access on the owner thread.** Starting operations, polling or resetting
   futures, and dropping Flux objects must occur there. Do not use a lock as a substitute
   for ownership; it cannot make non-atomic reference counts or aliased C objects thread-safe.
3. **Offload data, not Flux objects.** Implemented handler workers receive owned `Send` inputs;
   request decoding and all Flux response operations run locally. Tokio can use its blocking
   pool only when constructed with a multi-thread runtime. Smol can use its local executor or
   an optional caller-driven `Send` worker executor, but it has no blocking scheduler, and its
   `spawn_blocking` and `spawn_blocking_stream` registration methods always return an error.
   The Smol driver itself creates no worker threads. Cancellation is cooperative: external
   Smol executors must continue to be driven, and an already-running Tokio blocking closure
   cannot be forcibly stopped.
4. **Make runtime and resource ownership explicit.** Implemented: constructors take a
    caller-supplied Tokio runtime or Smol local executor; the optional Smol worker executor is
    also caller-supplied. The `async_driver` implementation modules are private and its public
    API is explicitly re-exported. `AsyncDriver` exposes `initialize`, `start`, `stop`, `wait`,
    `run`, and `is_running`, and associates a backend-specific shutdown-token type. `TokioDriver`
    uses `TokioShutdownToken`; `SmolDriver` uses `SmolShutdownToken`. Both implement the
    runtime-independent `ShutdownToken` trait. Application code imports `AsyncDriver` for
    lifecycle and token methods and `AsyncHandlerDriver` for request-handler registration.
    Streaming responses use a bounded `async-channel` queue. After shutdown, pending local tasks
    are cancelled/dropped rather than drained. Handler guards remain caller-owned and should be
    unregistered before releasing the Flux handle. The unsafe `override_shutdown_handler` API
    implements the broker-shutdown override; callers must uphold its documented `flux::name` aux
    storage safety contract.
5. **Provide handler task helpers.** Implemented APIs provide `spawn`, bounded `spawn_stream`,
   Tokio-only-when-multithread `spawn_blocking` variants, and a stream channel. Decode and worker
   errors are converted to RPC errors; response-send failures are logged, but their follow-up
   teardown policy remains TODO. No-response requests are run without sending responses. Handler
    guards stop matching and request cancellation when dropped; detached worker cancellation is
    cooperative and worker lifetimes still depend on the selected executor.

Async-driver unit tests are under `src/async_driver/tests/`. Broker-backed integration tests in
`tests/async_driver.rs`, `tests/async_driver_smol.rs`, and `tests/async_wrappers.rs` are included
in `cargo xtask test-broker-rpc`; the unit tests are run separately.

Phase 2 verification passed; user sign-off remains. The message-copy API convention itself
has been implemented; independently copied messages remain `!Send`, as described below. The
`get_flux` use in callback panic reporting has been reviewed against Flux 0.89: its future retains
the associated handle or the temporary wait-context clone, and safe Rust wrappers are local;
external aliases must not access the underlying objects concurrently. This does not resolve the
separate panic-payload or teardown-reentrancy cases in `OUTSTANDING_ISSUES.md`.

### Alternatives considered

- *Move Flux operations through `Send` futures and extract only owned outputs.* Rejected:
  it loses access to the actual `OwnedFluxFuture` required for reset and streaming.
- *One shared lock around the handle.* Keeps the current API shape, but does not make
  aliased C objects or non-atomic reference counts safe. Rejected.

## 2. Which types are `Send`

**Status:** Phase 2 source review completed for the sampled Flux versions below; this is evidence
for the agreed policy, not an upstream thread-safety guarantee.

A `Send` wrapper must permit movement to another thread without races or violations of native
lifetime and thread-affinity requirements. C aliases require particular care: movement must not
permit conflicting access on the original thread. Unsafe raw-pointer constructors place the
relevant validity, aliasing, and thread-safety obligations on their callers.

| Type | `Send` | Reason |
|---|---|---|
| `Idset`, `Hostlist` (owned and borrowed) | Yes | Standalone C data; `try_clone` makes a real copy. `Hostlist` has a mutable iteration cursor, so it stays `!Sync`. |
| `KvsTransaction`, `PluginArgs` (owned and borrowed) | Yes | No sharing `Clone`; ordinary wrapper operations do not expose the underlying `json_t`. Raw-pointer users must uphold the aliasing contract. |
| `Message` | `!Send` | `flux_msg_t` has a non-atomic reference count and a list link. `Clone` retains an alias, so moving one clone to another thread can race with an alias left behind. A deep copy alone does not make the aliasable wrapper safe to send. |
| `FluxHandle`, `Reactor`, `FluxFuture`, `Rpc`, `MsgHandler`, `KvsDir`, `Plugin` | No | Reference-counted aliases that point at each other; everything registered on a handle runs on the thread that runs its reactor. |
| `FluxReactorThread` | `Send`, not `Sync` | Owns a worker thread; concurrent use from several threads is not supported. |

`ThreadDriver` was removed. `FluxReactorThread` is a separate reactor-thread utility, not the
async driver abstraction.

The Flux source inspected in the Phase 2 audit supports exclusive movement of the four
currently `Send` wrappers: idset and hostlist own their data; transaction input is encoded into
an owned operation array; and plugin arguments own their JSON values while the Rust maps are
copies. Hostlist cursor methods return Rust-owned strings. No thread-affinity requirement was
found in the inspected source or headers, but that is not an upstream cross-version guarantee.
In particular, the Flux 0.89 `flux_kvs_commit` manual describes destroying the transaction after
completion, while the inspected implementation serializes the operations during the call. Do
not infer a broader transaction lifetime guarantee solely from this implementation. Borrowed
wrappers additionally depend on their native owner staying valid and avoiding conflicting access.
The cross-version pass sampled Flux v0.71.0, v0.83.0, v0.89.0, v0.91.0, and master as of Dec 14,
2026; it did not inspect every patch release, platform, build configuration, or future version.
No thread-affinity requirement was found in the sampled implementations. The Flux-native
hostlist copy allocation-failure issue is recorded separately in `OUTSTANDING_ISSUES.md`.

Note: decision 1 lets the `!Send` group be used by a local task on its owner thread. The
`AsyncFluxFuture` and futures that carry Flux objects are `!Send`; only separately owned
`Send` data may cross to worker tasks.

## 3. Cloning reference-counted Flux types

For Flux types reference-counted in C, `Clone` calls `to_owned` to increment the reference
count and return an owned wrapper to the same C object. A fallible independent clone uses
`TryFrom` to call the relevant C clone or copy operation, with `try_clone` as a wrapper around
`try_from`, following `FluxHandle`'s convention.

In particular, `Message::clone` retains a reference; it does not call `flux_msg_copy`. Independent
message copying follows the `TryFrom`/`try_clone` convention and retains the `copy_payload` option.
The convention is implemented. In Flux 0.89, `flux_msg_copy` creates a distinct message without
copying the original's aux data or JSON cache, but the current Rust type remains `!Send` even
after an independent copy.

Because `Clone` retains aliases, making the existing type `Send` would also allow aliases of one
native message to be used on different threads; its Flux 0.89 reference count is non-atomic.
An independent copy may be a candidate for a separately designed type with enforceable uniqueness,
but the inspected source does not establish a cross-version thread-safety guarantee. No new
cross-thread message API is introduced by this audit; message handlers receive borrowed messages.

## Verification status

On Dec 14, phase-level checks on Flux 0.89.0 passed: formatting, strict all-feature Clippy,
workspace all-target/all-feature and no-default-feature checks, the full all-feature broker suite
(1,157 unit, 13 integration, 7 doc tests), the no-default-feature suite (1,107 unit, 7 doc tests),
and `cargo xtask test-broker-rpc`. Focused Valgrind runs passed for futures (133), async drivers
(47), and thread-trait/handoff tests (2), with zero reported errors or definite or indirect leaks.
Valgrind reported possibly lost allocations, and these tests do not exercise the deferred
teardown-reentrancy hazard. Re-run relevant checks after later changes.

The following verifications passed on Dec 11, 2026; rerun relevant checks after later edits:

- `cargo fmt --all -- --check`
- `cargo clippy --all-targets --all-features -- -D warnings` for the default package
- `cargo check --workspace --all-targets --all-features`
- `timeout 600 flux start cargo test --all-features`: 1,154 unit tests, 13 integration tests, and 7
  doctests, before the final initializer-reentrancy regression test, which passed separately
- `cargo xtask test-broker-rpc`: success with the real Tokio broker module and streaming
- Valgrind: `future` 131 tests after bounded continuation slots, zero errors and zero definite
  leaks. Earlier `async_driver` (46) and `msg_handler` (37) runs also passed. These checks do not
  cover the separate teardown-reentrancy hazard documented in `OUTSTANDING_ISSUES.md`.

On Dec 14, focused all-feature driver (47) and future (132) unit tests, Tokio and Smol
broker-backed driver tests (9 and 2), and Tokio async-wrapper integration tests (2) passed. The
driver and handler thread-trait assertions and Smol drop-thread check were added afterward and
checked separately, along with formatting and strict all-feature Clippy.

Also on Dec 14, `flux_future_then` source was compared across the v0.71.0–v0.91.0 minor release
tags, v0.83.1, and master at `cd3e58bfabff474edb386baff08b8a2558b89e9a`. The identical function
body returns errors before installing callback pointers and invokes the initializer afterward;
it can still alter watcher or timeout state before failing. This supports callback-pointer
rollback for the checked snapshots, not a guarantee for uninspected patches or future versions.
The failed-replacement regression passed on Flux 0.89.0.

## Phase 2 completion status

Implemented driver and handler behavior is described above; verification passed and user
sign-off is pending. In particular, Smol's optional external worker executor is not an internal
thread pool, and neither
it nor the local executor supplies a blocking scheduler. Both Smol blocking registration APIs
return an error without registering/running the callbacks. Tokio single-thread mode runs local
Flux tasks on the caller thread and rejects blocking-handler registration. Verification results
are recorded above with their timing qualification; rerun relevant checks after subsequent edits.

Known issues outside the scheduled phase work are recorded in `OUTSTANDING_ISSUES.md` for eventual
migration to GitHub once the code is upstreamed to `flux-framework/flux-rs`. In particular, the
user has explicitly deferred the rare future teardown/reactor-reentrancy case; recording it does
not schedule its implementation as part of Phase 2.
