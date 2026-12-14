# Flux-Core Rust API

This repo provides a high-level Rust API for LLNL's [Flux's resource manager](https://flux-framework.org/), primarily
the [flux-core](https://github.com/flux-framework/flux-core) component.

## Dependencies

The most important dependency of the Flux-Core Rust API is `flux-core` version 0.71.0 or higher.
Earlier versions of `flux-core` are not supported due to certain functionality not being
present for `flux_reactor_t` (e.g., reference counting) that are critical to implementing the Rust API.

The Flux-Core Rust API has the following Rust dependencies (specified in `Cargo.toml`):
<table>
  <tr>
    <th>Crate Name</th>
    <th>Version</th>
    <th>Build Dependency?</th>
    <th>Required?</th>
    <th>Required Features</th>
    <th>Optional Features</th>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/semver">semver</a></td>
    <td>1.0</td>
    <td>✅</td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://github.com/flux-framework/flux-sys-rs">flux-sys</a></td>
    <td>0.3.0</td>
    <td></td>
    <td>✅</td>
    <td>core, idset, hostlist</td>
    <td>jobtap</td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/serde">serde</a></td>
    <td>1.0</td>
    <td></td>
    <td>✅</td>
    <td>derive</td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/serde_json">serde_json</a></td>
    <td>1.0</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/bitflags">bitflags</a></td>
    <td>2.8</td>
    <td></td>
    <td>✅</td>
    <td>serde</td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/libc">libc</a></td>
    <td>0.2</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/errno">errno</a></td>
    <td>0.3</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/thiserror">thiserror</a></td>
    <td>2.0</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/pastey">pastey</a></td>
    <td>0.2</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/chrono">chrono</a></td>
    <td>0.4</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/url">url</a></td>
    <td>2.5</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/indexmap">indexmap</a></td>
    <td>2.14.0</td>
    <td></td>
    <td>✅</td>
    <td></td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/nix">nix</a></td>
    <td>0.31</td>
    <td></td>
    <td>✅</td>
    <td>fs</td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/tokio">tokio</a></td>
    <td>1.0</td>
    <td></td>
    <td></td>
    <td>net, rt, macros, time</td>
    <td></td>
  </tr>
  <tr>
    <td><a href="https://crates.io/crates/smol">smol</a></td>
    <td>2.0</td>
    <td></td>
    <td></td>
    <td></td>
    <td></td>
  </tr>
</table>

## Building and Using in Other Projects

As with most Rust crates, building flux-core-rs and using it in
other projects is as simple as adding the following to your
`dependencies` table in `Cargo.toml`:

```toml
[dependencies]
flux-core = { version = "0.1.0", git = "https://github.com/flux-framework/flux-core-rs.git", branch = "main" }
```

> [!NOTE]
> The `flux-core` crate is not yet available on crates.io.
> So, users need to add the dependency directly via `git`, as
> shown above.

In addition to a default build, flux-core-rs also provides the
following Cargo features for optional functionality:
* `jobtap`: builds the high-level Rust API for jobtap plugins
* `tokio`: builds `flux_core::async_driver::TokioDriver` for driving Flux with a supplied Tokio runtime
* `smol`: builds `flux_core::async_driver::SmolDriver` for driving Flux with a supplied Smol local executor

### Async drivers

The optional async drivers integrate the Flux reactor with an executor you provide. The
`async_driver` module keeps its implementation submodules private and explicitly re-exports its
public API; use the re-exported types and traits rather than importing implementation modules.
Drivers do not create a runtime or move Flux work to a background thread. A Flux handle and the
futures that use it are thread-affine; keep them on the thread that drives the driver. Driver-local
futures may be `!Send` (for Tokio, they are queued with `spawn_local`). Phase 2 of the
thread-safety and async driver work is still in progress; the implementations described here do
not mean that the full safety audit or phase is complete.

The common `AsyncDriver` lifecycle is `initialize(handle)`, then `start()`, then `wait()` (or
`run()`, which calls `start()` followed by `wait()`). `start()` only schedules reactor processing;
it does not drive the executor. `wait()` drives it on the calling thread until the driver stops.
`AsyncDriver::Shutdown` is the backend-specific shutdown-token type: `TokioDriver` uses
`TokioShutdownToken`, while `SmolDriver` uses `SmolShutdownToken`. Both implement the
runtime-independent `ShutdownToken` trait. Get the token with `shutdown_token()` and call
`cancel()` to request shutdown. Cancellation is cooperative: futures that never yield can delay it.
`stop()` also requests cancellation. After a Tokio driver is stopped, it cannot be started again;
its `wait()` cancels and drops remaining local tasks rather than draining them. Unregister handlers
and release Flux objects in a controlled order before shutting down either driver.

Import `AsyncDriver` for lifecycle and shutdown-token methods, `ShutdownToken` for token methods,
and `AsyncHandlerDriver` when registering request handlers (`spawn`, `spawn_stream`, and the
blocking variants). An application using all three APIs imports the corresponding traits:

```rust,ignore
use flux_core::async_driver::{AsyncDriver, AsyncHandlerDriver, ShutdownToken};
```

Streaming handlers use a bounded `async-channel` queue, with capacity supplied to `spawn_stream`
or `spawn_blocking_stream`. The capacity must be between 1 and 65,536 responses, and the
queue storage is allocated per request. A handler's decoder receives a borrowed request on the
reactor thread and returns owned `Send` data for the worker. For asynchronous replies, the
driver retains a reference to the original request message; it does not copy its payload.

For Tokio, enable the `tokio` feature and add Tokio as a direct dependency so your application can
construct and pass in its runtime. The driver requires runtime I/O and time support. A current-
thread runtime keeps Tokio's async tasks on the calling thread. The driver's blocking handler
registration APIs require a multi-thread runtime and return an error with a current-thread runtime.
With a multi-thread runtime, handler blocking work uses Tokio's blocking pool; a running blocking
closure cannot be forcibly stopped and may outlive the driver. `TokioDriver` does not create an
additional runtime.

```toml
[dependencies]
flux-core = { version = "0.1.0", git = "https://github.com/flux-framework/flux-core-rs.git", branch = "main", features = ["tokio"] }
tokio = { version = "1", features = ["rt", "net", "time"] }
```

```rust,no_run
use std::time::Duration;

use flux_core::async_driver::{AsyncDriver, TokioDriver};
use flux_core::handle::{FluxHandle, HandleFlags};

fn main() -> flux_core::error::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let handle = FluxHandle::new_from_str_uri("", HandleFlags::NONE)?;
    let mut driver = TokioDriver::new(runtime);
    driver.initialize(handle)?;

    let shutdown = driver.shutdown_token();
    driver.spawn_local(async move {
        // Replace this with application work; cancel the driver when done.
        tokio::time::sleep(Duration::from_millis(10)).await;
        shutdown.cancel();
    });
    driver.run()
}
```

The Smol driver takes a `smol::LocalExecutor<'static>` by value; add `smol` as a direct dependency
to construct that executor, then call `initialize`, `start`, and `wait` in the same way. Its `wait()`
uses a poll-and-tick loop to check Flux readiness, schedule reactor ticks, and pump the supplied
local executor. The driver creates no worker threads. Handler workers run cooperatively on that
local executor by default. To run `Send` handler futures elsewhere, use
`SmolDriver::with_worker_executor(local_executor, Arc<smol::Executor<'static>>)` and drive the
provided worker executor yourself. To also specify the reactor polling interval, use
`SmolDriver::with_worker_executor_and_sleep_duration`. This is an optional external executor,
not an internal pool.
Neither Smol mode provides a blocking scheduler: `spawn_blocking` and
`spawn_blocking_stream` always return an error and do not register or invoke their callbacks,
including when an external worker executor is configured. Worker futures must yield; cancellation
is cooperative, and an external worker executor must keep running to observe cancellation. A worker
that blocks or never yields may outlive the driver. Smol's `Async`, `Timer`, or global executor may
independently start async-io's helper thread; enabling the `smol` feature or using the driver's own
poll-and-tick loop alone does not start that helper thread.

Both drivers keep Flux access and response handling on the reactor thread. Async handler `spawn`
workers receive only owned `Send` data, and bounded `spawn_stream` workers send raw response
payloads through the bounded `async-channel` queue to the local response task. Worker/decode errors
are returned to the RPC caller; failed response sends are logged. Keep the returned handler guard
alive while accepting requests, and unregister handlers before releasing the handle or stopping the
driver. Driver shutdown drops pending local work instead of draining it. `ShutdownToken`
cancellation is runtime-independent, but worker cancellation remains cooperative.

Handler registration rejects Flux handles configured with `NONBLOCK`: a partial response cannot
be retried safely. Keep the handle blocking after registration. A blocked response send can stall
the reactor and delay shutdown; response failures are logged but are not yet surfaced to the driver.

Flux message callbacks can be registered with the public `OwnedMsgHandler::new`, then started with
`start()`; call `stop()` before releasing them. The callback receives an owned handle and borrowed
handler/message arguments and runs as a Flux reactor callback, not as a `!Send` async future. Keep
handlers and their captured Flux state on the reactor thread, and hand off only owned, non-Flux data
to work on another executor or thread.

> [!WARNING]
> The `jobtap` feature is **not covered by integration tests**. The `tests/test_jobtap_plugin`
> fixture is an empty placeholder, it is not part of the Cargo workspace, and
> `cargo xtask build-fixtures` / `cargo xtask test-broker-rpc` do not build or load it. The
> `jobtap` code is compiled and linted in CI (`--all-features`), and the underlying `Plugin`
> callback handling is unit tested (`src/tests/test_plugin.rs`), but nothing yet loads a
> Rust jobtap plugin into a running job manager. In particular, `JobtapPlugin::register_service`
> and the `create_jobtap_entrypoint!` macro have no tests at all. Treat this feature as
> experimental until that fixture exists.

## Examples

TBA

## Copyright and License

The Flux-Core Rust API is distributed under the terms of the GNU Lesser General Public License v3.0. All new contributions must be made under this license.

See [LICENSE](LICENSE)
and [NOTICE.LLNS](NOTICE.LLNS)
for details.

SPDX-License-Identifier: LGPL-3.0
LLNL-CODE-XXXXXX
