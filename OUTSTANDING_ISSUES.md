# Outstanding issues

Findings retained for later triage, including possible migration to GitHub after this code is
upstreamed to the public `flux-framework/flux-rs` repository. These are not automatically part
of the current phased hardening plan. Revalidate each finding against the then-current code and
Flux versions before opening an issue. Evidence in `.reviews/` is local and gitignored; GitHub
issues must include the relevant reproduction and context rather than relying on those files.

## Flux hostlist copy can crash on allocation failure

**Status:** Flux-native source-review finding; not reproduced. Independent of thread transfer.

In Flux v0.71.0, v0.83.0, v0.89.0, and v0.91.0, `hostlist_copy` creates a hostlist with room for
16 internal ranges. When copying more than 16 ranges, it calls `hostlist_resize` without checking
the result. The resize overwrites its range-array pointer with `realloc`'s return value; if that
allocation fails, the subsequent copy loop dereferences the null pointer. This crate's safe
`Hostlist::try_clone` calls `hostlist_copy` and can encounter the native failure. Individual
hostnames may be compressed into ranges, so the condition is **more than 16 internal ranges**,
not merely more than 16 hosts.

**Future work:** Confirm with allocation-failure injection, report or verify the fix in Flux
itself, and identify affected releases. The inspected master source checks resize failure, but
its fix has not been tested here or mapped to a release.

## Future callback can run during native teardown

**Status:** Reproduced on Flux 0.89; deliberately deferred by the user. This affects an ordinary
future, not just composite futures. It is a memory-safety issue, but the triggering destructor
behavior is expected to be rare.

**Trigger:** Register a continuation that captures a value whose Rust `Drop` implementation runs
the same reactor. Fulfill the future, then drop its last reference before the continuation watcher
dispatches. Flux 0.89 destroys future aux data before destroying that watcher. Dropping the captured
value during aux cleanup can re-enter the reactor and dispatch the continuation against the future
and callback state while they are being destroyed.

**Evidence:** A standalone safe-Rust reproduction segfaulted; Valgrind reported invalid reads and
writes. The bounded callback slots and their temporary strong references protect callbacks already
executing during replacement, but do not establish safety when dispatch begins during final native
teardown. Existing passing Valgrind filters do not exercise this case. Local review:
`.reviews/future_slot_rereview_summary.md`.

**Future work:** Determine how to prevent dispatch before user capture destructors run, including
C-owned references and reentrant cleanup. Consider whether Flux needs to stop/detach watchers
before destroying aux data; validate against supported Flux versions and add a regression test.

## Reporting a future callback panic can block waiting for a broker

**Status:** Reproduced in a test on Flux 0.89 with `FLUX_URI=loop://`; deliberately deferred.
Normal test execution under `flux start`, with a live broker, passed. The full range of affected
connectors and production conditions has not been established.

**What happens:** Rust catches a panic from a future callback so that it does not unwind into C.
If the future has an associated Flux handle, the panic reporter tries to log the error using that
handle. In the observed case, Flux logging first tried to determine the broker rank. Because the
rank was not cached, Flux sent an `attr.get` RPC and synchronously waited for its response. The
loop connector had no broker responding to that RPC, so the reporting call blocked and never
returned. The original panic was caught; the hang occurs **while reporting it**, not while
unwinding it.

**Reproduction:** Run `initializer_panic_is_contained_in_then_and_wait_contexts` with
`FLUX_URI=loop://` on Flux 0.89. The test associates a handle with a future, whose initializer
fulfills the future and then intentionally panics. Calling `then` or `wait_for` invokes the
initializer synchronously; the panic reporter then blocks in the nested rank RPC. The outer
`wait_for(1.0)` timeout does not bound this separate synchronous logging operation. The test
passes when run under `flux start` because a broker answers the request. A debugger observed the
blocked logging/rank-RPC path; no general claim about all logging failures or connectors is made.

**Future work:** Decide whether panic reporting can avoid unbounded synchronous broker requests
while preserving useful logging, and test the chosen behavior with a bounded subprocess timeout.
Until then, run the initializer-panic test with a real broker.

## Forced broker-module removal can abort the broker

**Status:** Reproduced on Flux 0.89; deferred, with ownership and remedy still to be determined.

In a disposable broker, `flux module remove --cancel` caused the broker to abort with
`FATAL: exception not rethrown` when POSIX thread cancellation unwound through the Rust module
entrypoint's `catch_unwind`. The reproduction covered Tokio, token-shutdown, and plain reactor
module modes. Normal module removal succeeded. Do not treat forced removal as a safe fallback
for a stalled Rust module. Local review: `.reviews/async_shutdown_review_summary.md`.

**Future work:** Investigate a cancellation-safe Rust/native boundary and add a broker-survival
regression test. Verify behavior with newer Flux and in the upstream hosting environment.

## Jobtap unload and native dispatch lifetime

**Status:** Source-review concern on Flux 0.89; not reproduced with a real Rust jobtap plugin.

A jobtap service that runs nested broker dispatch may allow plugin removal to destroy its native
handler and unload its DSO while the service callback is still executing. Retaining a Rust callback
cell alone does not establish native-handler or DSO lifetime. The same review raised a separate
case where an ordinary callback drops the last handle and handler while C's dispatcher is still
using them. Local review: `.reviews/msg_handler_review_summary.md`.

Internal `flux.rust.*` plugin aux keys are now reserved by the public plugin aux methods, and
jobtap service callback state is stored before native registration. Those changes address parts
of the earlier review; they do not establish safe unload or dispatcher lifetimes.

**Future work:** Confirm the paths with a real jobtap fixture, including reentrant unload and
last-handle destruction, then determine whether native lifetime pinning, an API restriction, or
an upstream change is required. The existing Phase 5 fixture is scheduled, but the lifetime fix
itself has not been scheduled.

## Handler transport backpressure can stall shutdown

**Status:** Known design limitation; the blocked-send shutdown behavior has not been reproduced.

Async handlers send responses synchronously on the Flux owner thread using a blocking handle.
Transport backpressure can therefore prevent that thread from ticking the reactor or observing
shutdown. Failed response sends are logged but not surfaced to the driver owner. Handler
registration rejects nonblocking handles: on Flux 0.89's local connector, a send can retain
partial-write state on `EAGAIN`, and retrying `flux_respond_raw` creates a new response rather
than safely resuming the prior one. The earlier nonblocking failure was broker-reproduced;
registration rejection is a mitigation, not a solution for blocking backpressure.

**Future work:** Investigate connector-supported resumable sending or another owner-thread-safe
approach; establish response-failure and shutdown policy, and test sustained backpressure.

## Composite-future native lifetime and failure paths

**Status:** Flux 0.89 source-review findings with interim `unsafe` Rust APIs; not all paths have
been reproduced. The user asked that these not automatically expand Phase 2.

Native chain and collective callbacks can retain raw predecessor, successor, or parent pointers
whose lifetime is not protected by the Rust wrapper. Chain setup failure can leave partial native
state or destroy a successor before returning it; an intermediate callback can be invoked again
after consuming its adopted reference. A failed `flux_future_push` can also leave an extra child
reference, depending on where native insertion failed. `chain`, `and_then`, `or_then`,
`continue_with_future`, and the wait-all/wait-any constructors currently require `unsafe` and
document caller obligations; those contracts are an interim restriction, not proof that native
failure paths are sound. Local review: `.reviews/unsafe_composite_future_review_summary.md`.

**Future work:** Agree on scope, reproduce the relevant failure paths, and determine whether a
safe Rust adapter or changes in Flux are needed for callback detachment and ownership. Add
failure-injection and lifetime tests.

## Future callback registration failure can reserve an unused slot

**Status:** Source-review finding; not separately reproduced after the bounded-slot change.

The Rust `then` path records synchronous/chain reservation markers before calling Flux and keeps
them if registration fails. For example, a `then` attempt without a reactor can return `EINVAL`
while later attempts to construct an `AsyncFluxFuture` or chain on the same future remain rejected,
even after a reactor is attached. The current callback-slot rollback preserves the previous
callback, but does not restore those reservation markers. Local review:
`.reviews/future_slot_correctness_review.md`.

**Future work:** Distinguish in-progress from committed reservations and define rollback against
each supported Flux version's failure behavior, including reentrant initialization.

## Future initializer reentrancy and panic containment

**Status:** Source-review concerns; applicability after the latest slot changes needs revalidation.

The native-registration guard prevents recursive `then` registration during setup, but a user
initializer may still re-enter initialization through other paths such as `get` or `wait_for`.
Separately, a callback or aux destructor may panic with a payload whose own destructor panics;
some C-boundary reporting/destruction paths need review to ensure a second panic cannot escape
through `extern "C"`. Local reviews: `.reviews/future_slot_correctness_review.md` and
`.reviews/msg_handler_correctness_review.md`.

**Future work:** Reproduce independently where possible, audit initializer entry and C-boundary
panic containment, and add subprocess tests for abort-prone cases.

## Fulfillment after a fatal future error can leak a result

**Status:** Flux 0.89 source-review finding; not yet reproduced with the Rust wrapper.

Flux 0.89's `flux_future_fulfill` returns without adopting or freeing the supplied result once a
fatal error is set. The Rust wrapper transfers a boxed result to that void-returning call, so this
path may leak the box. This is separate from the already-fixed error path in `fulfill_next`.

**Future work:** Reproduce and determine how to preserve ownership safely without introducing a
check/use race or relying on undocumented behavior; consider an upstream API fix.
