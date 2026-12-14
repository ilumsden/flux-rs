# Handoff: flux-core-rs hardening work

Status as of Dec 14, 2026. Read this first, then `docs/DESIGN_DECISIONS.md`.
Full findings from the original code review are in `.reviews/` (gitignored, local only);
`.reviews/ffi_review.md` has the most detail.

## Project
`flux-core-rs` is a Rust wrapper over Flux's C API (`flux-sys`). It is WIP with an open
upstream PR, so **breaking API changes are allowed**. Work is done in phases, one at a time.

The current branch includes commits for build configuration (`5321520`), Flux test-instance
cleanup (`686ae6d`), callback/thread-safety and async-driver work (`ec6088e`), and devcontainer
setup (`ec7c685`). The handoff is tracked; `.reviews/` remains local and ignored.

Ground rules from the user:
- **Do not read `SURROGATE_SERVICE_DESIGN.md`** until the user says so (planned after this plan).
- No `CHANGELOG.md` entry is needed (the file does not exist; user said to ignore it).
- Log errors with `flux_log_error!` when a `FluxHandle` is safely available. Print
  (`eprintln!`) only in functions that cannot return a `Result`.
- Plan before large changes, and get the user's decision on open questions.
- Record known issues not scheduled by the phased plan in `OUTSTANDING_ISSUES.md`; migrate them
  to GitHub when the code is upstreamed to `flux-framework/flux-rs`. Do not automatically treat
  that file as a commitment to fix every entry during the current phase.

## Environment gotchas
- Work in `/workspaces/flux-core-rs` (devcontainer with Flux at `/usr/bin/flux`).
- The shell **refuses `rm -rf`**. Leftover scratch dirs in `target/` (`oldcode-*`,
  `scratch-tokio154*`, `phase1-backup`) must be deleted by the user.
- `/tmp/opencode` is not writable. Use `mktemp`.
- Always use `timeout` and `< /dev/null` for anything that starts Flux.
- C reference sources were downloaded to `/tmp/*_ref.c` and `/tmp/ref_*.c` (flux-core master).
  They may be gone; re-fetch from `raw.githubusercontent.com/flux-framework/flux-core/master/src/common/libflux/`.

## Verification notes

The following checks passed on Dec 11, 2026. Re-run relevant checks after further edits.

Useful commands (run in the Flux environment):
```
cargo fmt --all -- --check
cargo clippy -p flux-core --all-targets --all-features -- -D warnings
cargo check --workspace --all-targets --all-features
timeout 600 flux start cargo test --all-features < /dev/null
timeout 300 cargo xtask test-broker-rpc < /dev/null               # integration test
# Use Cargo's artifact output to select the all-features test binary:
bin=$(cargo test --all-features --no-run --message-format=json | python3 -c \
  'import json,sys; [print(x["executable"]) for l in sys.stdin if (x:=json.loads(l)).get("reason")=="compiler-artifact" and x.get("target",{}).get("name")=="flux_core" and x.get("profile",{}).get("test") and x.get("executable")]')
timeout 900 flux start valgrind --error-exitcode=9 --leak-check=full \
  --show-leak-kinds=definite --errors-for-leak-kinds=definite "$bin" --test-threads=1 <filter> < /dev/null
```
Verified:
- On Dec 14, phase-level checks on Flux 0.89.0 passed: formatting, strict all-feature Clippy,
  workspace all-target/all-feature and no-default-feature checks; the all-feature broker suite
  (1,157 unit, 13 integration, 7 doc tests); the no-default-feature suite (1,107 unit, 7 doc
  tests); and `cargo xtask test-broker-rpc`. Targeted Valgrind passed for futures (133), async
  drivers (47), and thread-trait/handoff tests (2), with zero reported errors or definite or
  indirect leaks. It reported possibly lost allocations; these tests do not exercise the deferred
  teardown-reentrancy hazard.
- `cargo fmt --all -- --check` passed.
- `cargo clippy -p flux-core --all-targets --all-features -- -D warnings` passed for the default package.
- `cargo check --workspace --all-targets --all-features` passed.
- `timeout 600 flux start cargo test --all-features` passed: 1,154 unit tests, 13 integration tests,
  and 7 doctests, before the final initializer-reentrancy regression test was added; that test passed
  separately.
- `cargo xtask test-broker-rpc` passed, including the real Tokio broker module and streaming.
- Valgrind completed with zero errors and zero definite leaks for `future` (131 tests) after
  the bounded-continuation-slot change. Earlier `async_driver` (46) and `msg_handler` (37) runs
  passed as well. These checks do not cover the separately reproduced teardown reentrancy hazard.
- On Dec 14, the focused all-feature async-driver (47) and future (132) unit tests, Tokio and
  Smol broker-backed driver tests (9 and 2), and Tokio async-wrapper integration tests (2) passed.
  These runs preceded the subsequent trait-assertion and Smol drop-thread test edits; those edits
  were checked separately.

These results apply to the tested revisions, not later edits; rerun the relevant checks after
subsequent changes.

## Done

### Phase 0 (small fixes)
- Strings kept alive through C calls in `job.rs` (`raise`, `cancel`).
- `Rpc::get_raw` uses the returned length. Message getters handle null. `Message::get_string`
  now returns `Option<&str>`.
- Jobtap callback heap-allocated. Debug prints removed. `errno::set_errno` replaces
  `__errno_location`. errno captured before cleanup on failure paths.
- `PanickingAllocator` and `set_global_panicking_allocator!` removed.
- 3 stale tests and 3 clippy warnings fixed.
- Tokio: kept the `AsyncFdRegisterCompat` shim in `src/async_driver/tokio.rs`. The fallback uses
  `AsyncFd::new` (not `try_new`), while newer Tokio versions use the inherent `register` method.
  The shim was tested on Tokio 1.53.1 and 1.54.1; later async-driver work changed the manifests.
- `xtask/src/flux_utils.rs`: the Flux instance now waits on stdin instead of `sleep inf`, and
  the guard shuts it down cleanly. This fixed a hang caused by an orphaned `sleep inf`.

### Phase 1 (callback ownership) - complete
Root cause: Flux keeps a raw pointer to a callback, but the Rust state lived in a wrapper that
could be dropped sooner, or was consumed on the first call.
- Shared helpers in `src/callback_store.rs`: `CallbackCell` (Arc cell; the trampoline takes
  its own reference per call), `aux_get_or_create`, `anchor_reactor`. Future continuations now
  use their own bounded per-future slots, as described under Phase 2.
- Futures (`src/future/sync_future.rs`, `async_future.rs`): continuations, the
  `FluxFuture::new` initializer and the reactor reference live in the C future's aux storage.
  `then`/`and_then`/`or_then` callbacks are now `FnMut(&mut BorrowedFluxFuture)`. New
  `chain(on_success, on_error)`. `and_then`/`or_then` take `self`; `continue_with_future`
  takes an `OwnedFluxFuture`; new `continue_without_result`. `fulfill_next` leak fixed.
  `AsyncFluxFuture` rewritten (wakes outside the lock, no leak on early drop).
- Message handlers (`msg_handler.rs`): closure in a `CallbackCell`, so a handler can destroy
  itself while running. Re-entrant invocation is refused and logged.
- Plugins (`plugin.rs`) and jobtap (`jobtap.rs`): callbacks live in the C plugin's aux
  storage. `Plugin::get_handler`/`match_handler` return a `PluginHandler` (an `Arc` to the
  callback that stays valid after removal or plugin destruction). `PluginHandler::call` runs
  the cell directly, not through `flux_plugin_call` (which looks up by topic and cannot target
  a retained handler). `remove_handler` still returns `Result`; an error means the C call failed.
- Comms error handler and `set_reactor` (`handle.rs`): the closure lives on the root handle
  (Flux stores the callback there); the reactor reference belongs to the C handle.
  `try_clone` records the root. `set_comms_error_handler` on a clone made by C code returns an error.
- Panics in future callbacks are logged via `flux_log_error!` when the future has a handle,
  otherwise `eprintln!` (`report_callback_panic`).

### Docs
- `docs/DESIGN_DECISIONS.md` records the async and `Send` decisions below.
- README has a warning that `jobtap` has no integration tests.

## Decisions
1. Breaking changes are acceptable.
2. **Async model:** run a local Flux task and reactor on one owner thread. `AsyncFluxFuture`
     remains `!Send` and yields the actual `OwnedFluxFuture`, preserving reset and streaming.
     Keep Flux objects on the owner thread; handlers may offload independently owned `Send`
     data. Tokio blocking handlers require a multi-thread runtime and are rejected on a
      current-thread runtime. Smol creates no worker threads and has no blocking scheduler, so
      its blocking registration methods always return an error; an optional worker executor is
      supplied and driven by the caller. The user supplies runtime/resources to constructors;
      the driver trait initializes the Flux handle and exposes its lifecycle. Cancellation is
      runtime-independent. The unsafe `override_shutdown_handler` API implements the broker
      shutdown override; callers must uphold its documented `flux::name` aux-storage safety
      contract. See `docs/DESIGN_DECISIONS.md`.
3. **`Send` policy:**
   - Keep `Send` on `Idset`, `Hostlist`, `KvsTransaction`, `PluginArgs` (owned and borrowed).
   - `Message::clone` retains a C reference via `to_owned`, not deep-copy. Independent copying
     follows the `TryFrom`/`try_clone` convention and preserves the payload-copy option. Because
     clones alias the same C object, the current `Message` wrapper cannot safely be `Send`; review
     a separate uniqueness guarantee if cross-thread message transfer is needed, and use borrowed
      handler messages. The copying convention and sampled native-source audit are complete;
      independently copied messages remain `!Send` in the existing aliasable type.
   - Remove `Send` from `FluxHandle`, `Reactor`, `FluxFuture`, `Rpc`, `MsgHandler`, `KvsDir`, `Plugin`.
   - `FluxReactorThread` loses `Sync`.
4. Keep `AsyncFd::new` in the Tokio shim (no version floor change).
5. Keep `PluginHandler::call` as direct invocation. Cost: it does not set the plugin's
   `last_error` (errors come back as `Result`), and its argument handling mirrors the
   trampoline but was not compared line by line with `flux_plugin_call`.

## Phase 2: thread safety and async drivers (verification complete; awaiting sign-off)

Implemented so far:
- `AsyncFluxFuture` remains local (`!Send`) and resolves to the actual `OwnedFluxFuture`.
  Async wrappers preserve Flux futures, including reset/streaming behavior.
- `AsyncDriver`, runtime-independent `ShutdownToken`, lifecycle methods, and local Tokio and
  Smol drivers are implemented. Tokio keeps Flux tasks on its owner-thread `LocalSet`; it
  accepts a supplied current-thread or multi-thread runtime. Smol owns a supplied local
  executor and creates no worker threads.
- The `async_driver` implementation modules are private and the supported API is explicitly
  re-exported. `AsyncDriver` associates each backend with its shutdown-token type:
  `TokioDriver` uses `TokioShutdownToken`, and `SmolDriver` uses `SmolShutdownToken`; both tokens
  implement `ShutdownToken`. `AsyncHandlerDriver` is the separate trait for handler registration.
  Application code imports `AsyncDriver` for lifecycle/token methods and `AsyncHandlerDriver` for
  `spawn` APIs. Streaming responses use a bounded `async-channel` queue.
- Smol handler workers run cooperatively on the local executor by default. An optional
  caller-supplied `Arc<smol::Executor>` can run `Send` worker futures; the caller must drive
  that executor. Smol has no blocking scheduler, so both blocking-handler registration methods
  always return an error without registering or invoking callbacks. Tokio blocking handlers
  require a multi-thread runtime; current-thread Tokio rejects them.
- Handler registration, bounded streaming, explicit owned-data handoff, RPC error responses,
  cancellation tokens, and handler guards are implemented. Worker cancellation is cooperative.
  Decoders receive a borrowed request; the local response task retains a native message reference
  only after decoding succeeds. The request payload is not copied by this retention.
  Tokio cannot forcibly stop a blocking closure after it begins. Smol's external worker must
  keep running to observe cancellation; a worker that blocks or never yields can outlive the
  driver. Failed response sends are logged; follow-up teardown policy remains TODO.
  Nonblocking Flux handles are rejected at registration because partial writes cannot safely be
  retried; blocking response sends can stall the owner thread under transport backpressure.
- The old `ThreadDriver` was removed. `FluxReactorThread` is a separate type; it creates its
  reactor on its worker, rejects a second start, uses a wakeable control watcher for shutdown,
  and propagates worker results.
- Driver lifecycle and handler tests exist, including Tokio current-thread rejection and Smol
  blocking-handler rejection. Driver unit tests are organized under `src/async_driver/tests/`;
  broker-backed driver integration tests are in `tests/async_driver.rs` and
  `tests/async_driver_smol.rs`, and `tests/async_wrappers.rs`; all run as part of
  `cargo xtask test-broker-rpc`. Verification details and their timing are recorded above.

Phase 2 audit findings and remaining sign-off:
- A cross-version source sample of `Idset`, `Hostlist`, `KvsTransaction`, and `PluginArgs`
  covered Flux v0.71.0, v0.83.0, v0.89.0, v0.91.0, and master as of Dec 14, 2026. The
  implementations reviewed are consistent with exclusive sequential transfer; no formal Flux
  thread-safety guarantee was found. This is not an exhaustive review of every supported patch,
  platform, configuration, or future version. A sequential owned-wrapper handoff test passed on
  installed Flux 0.89. Existing `Message` wrappers remain `!Send`, including independent copies;
  a cross-thread unique-message type would require a separate design and native evidence.
- Initial trait audit: only `Idset`, `Hostlist`, `KvsTransaction`, and `PluginArgs` retain explicit
  unsafe `Send` impls, each blanket over its ownership state. There are no explicit unsafe `Sync`
  impls. Idset/Hostlist copy through their C copy functions; the other two have no sharing
  `Clone`. The borrowed forms rely on the unsafe raw-pointer caller to uphold aliasing and
  lifetime assumptions. Their C ownership and transaction commit/serialization paths were
  inspected in the sampled versions; these observations are not a general upstream guarantee.
- Flux 0.89 source follow-up: `idset` stores its own tree and `hostlist` its own range array
  and cursor; their copy functions make independent data. A KVS transaction contains a Jansson
  ops array: `put_raw` encodes input into a new value and `flux_kvs_commit` serializes the ops
  into an RPC message during the call. Plugin arguments contain Jansson input/output values;
  the normal Flux callback invokes Rust synchronously, and Rust updates the arguments before
  returning. This supports exclusive, serialized movement but is not a general upstream
  thread-safety guarantee for all Flux versions, configurations, or C aliasing paths.
  On Dec 14, a further source pass found that Flux 0.89 message copies are distinct and do not
  copy aux data or the JSON cache, whereas `clone`/`to_owned` share a non-atomically
  reference-counted message. The current `!Send` policy therefore remains necessary for the
  aliasable wrapper; no change to the agreed four `Send` impls was justified by this pass.
  Flux's documented transaction lifetime wording differs from the sampled implementations; do not
  infer a broader guarantee from those snapshots. During this investigation, `Kvs::commit` was found to
  accept operation `KvsFlags` and forward them as distinct C commit flags; matching bit values
  can silently select different commit behavior. Record this as a Phase 4 correctness finding,
  not a `Send` conclusion.
  Owned/borrowed describe the Rust wrapper's destruction/lifetime policy, not different C
  object models. Scoped movement of a borrowed wrapper is not automatically unsound if its
  underlying object stays valid and is not accessed concurrently. The unsafe pointer-conversion
  contract now states the necessary validity and aliasing requirements. Compile-time tests in
  `src/tests/test_thread_traits.rs` enforce the agreed positive and negative trait policy across
  owned and borrowed wrappers and async result wrappers. Focused tests passed with all features
  and no default features, as did strict Clippy and the doctests. These tests enforce trait
  declarations; they do not establish C-side soundness. Do not change the previously agreed
  `Send` policy without discussing contradictory evidence with the user.
- Pointer-conversion error-path ownership is not uniform: for example, `OwnedKvsDir::from_raw`
  may fail before adopting its pointer, whereas `OwnedPluginArgs::from_raw` may adopt and then
  release it on error. Document or standardize individual behavior during the Phase 3 raw-pointer
  API work rather than assuming ownership is always returned on failure. Typed aux access also
  still needs a representation-safe design as already planned in Phase 3.
- The owner-thread audit covered async wrappers and async-driver startup, cancellation, shutdown,
  and error paths; tests cover specific behavior rather than proving all native callback paths.
- Initial owner-thread audit: `AsyncFluxFuture` returns the actual owned C future and its
  specialized RPC, KVS, and job wrappers reconstruct their synchronous results. Compile-time
  checks cover their `!Send`/`!Sync` status; local Tokio/Smol tests and streaming RPC integration
  cover some runtime paths. No reproducible Smol lifecycle defect was found in this pass.
  New focused tests cover Tokio reactor failure and cleanup, pending-drop waker/result cleanup,
  a synchronously reentrant wake/reset/re-arm, and real-broker async KVS/job wrappers. The latter
  test where Rust tasks resume and access results; they do not directly observe the native Flux
  callback thread. The integration tests use a unique key in the primary KVS namespace with
  bounded best-effort cleanup; a timed-out commit can race cleanup, and a timed-out waitable job
  can remain on a shared broker.
- The Dec 14 owner-thread pass traced the Tokio `LocalSet`, Smol's private local executor, and
  async RPC/KVS/job reconstruction: native state remains local, and workers receive only `Send`
  data. Compile-time assertions now cover both drivers and `AsyncHandler` as `!Send`/`!Sync`;
  Smol pending-task cleanup explicitly checks its drop thread. The broker wrapper tests still
  do not directly identify the native continuation callback thread. Existing exceptional paths
  remain tracked in `OUTSTANDING_ISSUES.md`; the separate `get_flux` audit is summarized below.
- `report_callback_panic`'s `unsafe get_flux` use was reviewed against Flux 0.89 on Dec 14.
  Flux retains the future's handle, and in `wait_for` context retains a temporary clone;
  the callback and local Rust wrappers run on the calling thread. Foreign aliases still must
  avoid conflicting concurrent access. A test covers initializer panics in both `then` and
  `wait_for` contexts after dropping the caller's handle. This does not resolve the separately
  tracked panic-payload, teardown-reentrancy, and panic-logging hang cases in
  `OUTSTANDING_ISSUES.md`. The initializer-panic test requires a real broker; it can hang on
  `loop://` while the reporter's rank lookup waits for a reply.
- The future-continuation implementation uses three slots (`then`, `and`, `or`);
  in-flight callbacks retain their own reference, so repeated streaming re-arms release retired
  callbacks. Tests cover replacement, reentrant invocation, registration failure, and repeated
  async re-wrapping. On Dec 14, source comparison of `flux_future_then` found the same function
  body in each v0.71.0 through v0.91.0 minor release, v0.83.1, and master at
  `cd3e58bfabff474edb386baff08b8a2558b89e9a`: its error returns precede callback-pointer
  writes, which precede initializer entry. This supports callback rollback on those snapshots,
  but not full watcher/timeout rollback; patch releases other than v0.83.1 and future versions
  were not checked. The failed-replacement regression passed on installed Flux 0.89.0. Existing
  reservation-marker and native composite failure concerns remain in `OUTSTANDING_ISSUES.md`.
- The reproduced future teardown/reactor-reentrancy hazard is deliberately deferred by the user;
  its reproduction and follow-up are in `OUTSTANDING_ISSUES.md`, not scheduled as Phase 2 work.
- Phase-level verification passed on the current tree; results are listed above. Phase sign-off
  remains pending. The Flux-native hostlist allocation-failure finding is documented in
  `OUTSTANDING_ISSUES.md` and is deferred.

Do not describe Phase 2 as signed off until the user approves. Smol's optional worker executor is externally supplied;
there is no internal thread pool or blocking scheduler, and `spawn_blocking` registration always
fails for Smol.

### Other findings recorded during Phase 2

These were discovered while implementing/reviewing Phase 2, but the user clarified that many of
the lifetime issues were not part of its agreed scope. They are recorded in the tracked-intended
top-level `OUTSTANDING_ISSUES.md`, along with evidence and caveats, rather than being scheduled
implicitly. They include composite-future lifetime/failure concerns, jobtap unload and dispatcher
lifetimes, forced module cancellation, and the deferred future teardown-reentrancy case. The
Phase 5 jobtap fixture remains scheduled; it does not itself resolve the lifetime concern.

## Remaining work

### Phase 3: API tightening
- Mark `FluxPtr::create_owned`, `TryFrom<flux_match>`, and the generated `mod_main` as `unsafe`.
- Build `Rpc`, `Getroot`, `Commit` only from correctly typed futures. Remove `DerefMut` on `Rpc`.
- Return owned values from aux, config and message getters instead of borrows that can be
  invalidated. Check aux types before casting.
- Reject `HandleFlags::CLONE` in the open constructors.
- `KvsDir`: `Send` was removed in Phase 2; its raw cursor transfer still drops the owning lifetime.

### Phase 4: Flux correctness
- `Kvs::commit` accepts operation `KvsFlags`, but Flux commit flags have different meanings;
  introduce the correct commit flags and test their wire behavior.
- Decode `JobResult` and `JobInfo` through wire structs. Live Flux sends `exception_occurred`
  (current code expects `exception_occured`), numeric `state`/`result`, string idset `ranks`,
  flat `exception_*` keys. Fix the misspelled public names (`occured`, `execption_type`).
- Jobspec: I/O paths need `type: "file"`. Binary filerefs need base64 and correct mode bits.
  Builders must reject zero counts (`nnodes(0)` divides by zero) and empty commands, and
  accept only version 1. `resource_counts()` must include parent multiplicity.
- Reject infinite durations (`inf` becomes JSON `null`). Check `JobUrgency` range before
  narrowing and when deserializing. Reject `PRE_SIGNED` on the typed submit API.
- `JobInfo::get_instance_info` panics (`unimplemented!`). `get_username` should use
  `getpwuid_r`. `UriResolverUri` should accept bare targets such as `.` or a job id.

### Phase 5: tests and tooling
- Separate remaining live-broker tests from unit tests. `src/tests/common.rs` now opens a fresh
  handle per call rather than sharing one process-wide; broader test separation remains. Assert
  real results instead of `is_ok()` on fake job ids. Stop mutating env vars in `src/tests/test_uri.rs`.
- xtask: bound the wait for the Flux URI (still a fixed 500 ms sleep plus an unbounded
  `read_line`), validate the URI, fix the broken `run_under_flux` macro arm, respect Cargo's
  target directory.
- `.devcontainer/postCreate.sh` must be idempotent. Make credential forwarding opt-in.
  Retire `.github/workflows/pull-request.yml` (plain `cargo test`, no broker).
- `build.rs` rejects the `FLUX_PATH` fallback (flux-sys reports 0.49.0).
- Implement the jobtap integration fixture (`tests/test_jobtap_plugin/src/lib.rs` is empty and
  not in the workspace). `JobtapPlugin::register_service` and the entrypoint macro are untested.
- Remaining low-severity review items are in `.reviews/`.

## Cost advice for the next model
The previous session was expensive. What drove it:
- Subagent reviews and exploration (3 parallel reviewers, plus two for the initial summary).
- Fetching very large pages (the Tokio changelog, a GitHub PR page) and re-reading big files.
- Re-running full suites and valgrind after every small edit.

Cheaper habits: use `grep` and targeted `read` ranges, avoid `webfetch` on changelogs (fetch
one specific file or use `curl | grep`), run only the relevant test filter while iterating, and
run the full suite plus valgrind once per phase.
