# Chapter 1: Big Picture Architecture

This chapter gives you the 30,000-foot view of Tokio: the workspace layout, the layered runtime architecture, the feature flag system, and how every major component connects together.

---

## 1.1 Workspace Crates

The Tokio repository is a Cargo workspace containing several crates:

| Crate | Path | Purpose |
|-------|------|---------|
| **tokio** | `tokio/` | The main runtime crate. Contains the scheduler, I/O driver, timer, task system, synchronization primitives, and networking types. |
| **tokio-macros** | `tokio-macros/` | Proc-macros for `#[tokio::main]` and `#[tokio::test]`. Generates the runtime bootstrap code so users do not have to write it by hand. |
| **tokio-stream** | `tokio-stream/` | Utilities for working with `Stream` (the async equivalent of `Iterator`). Provides adaptors, combinators, and wrappers. |
| **tokio-util** | `tokio-util/` | Higher-level utilities built on top of tokio: codecs, framing, `ReusableBoxFuture`, `CancellationToken`, `TaskTracker`, and more. |
| **tokio-test** | `tokio-test/` | Test harnesses and assertion macros for testing async code (`assert_ready!`, `assert_pending!`, mock I/O). |

The `tokio` crate is the heart of the project. Everything else is either a code generator (tokio-macros) or a convenience layer (tokio-stream, tokio-util, tokio-test).

---

## 1.2 Layered Architecture

Tokio follows a layered architecture. From the user's perspective, you interact with a thin public API. Under the surface, several subsystems are stacked on top of each other:

![High-Level Architecture](diagrams/01-high-level-architecture.svg)

![Layered Architecture](diagrams/07-layered-architecture.svg)

### How the layers interact

1. The **User API** (e.g., `tokio::spawn()`, `TcpStream::connect()`) delegates to the current runtime context via thread-local state.
2. The **Runtime Handle** (`runtime::Handle`) is the entry point. It holds a `scheduler::Handle` that dispatches to the active scheduler flavor.
3. The **Scheduler** (`CurrentThread` or `MultiThread`) owns the task queues, polls tasks, and parks on the driver when idle.
4. The **Driver Stack** is a layered wrapper. The outermost driver is the time driver, which wraps the signal driver (on Unix), which wraps the I/O driver (backed by `mio`). When the scheduler parks, it calls `driver.park()`, which propagates through all layers.

---

## 1.3 Feature Flags

Tokio uses Cargo feature flags extensively to allow users to compile only what they need. The key features are:

| Feature | What it enables |
|---------|----------------|
| `full` | Enables everything below. Convenience meta-feature. |
| `rt` | The core runtime: task system, current-thread scheduler, `block_on`. |
| `rt-multi-thread` | The multi-threaded work-stealing scheduler. Implies `rt`. |
| `net` | TCP, UDP, Unix sockets. |
| `io-util` | `AsyncReadExt`, `AsyncWriteExt`, `BufReader`, `BufWriter`, and other I/O combinators. |
| `io-std` | Async versions of `Stdin`, `Stdout`, `Stderr`. |
| `time` | Timers: `sleep()`, `interval()`, `timeout()`. Enables the time driver. |
| `sync` | Async synchronization primitives: `Mutex`, `RwLock`, `Semaphore`, `Notify`, channels. |
| `fs` | Async filesystem operations (backed by `spawn_blocking`). |
| `process` | Async child process management. |
| `signal` | Async signal handling. Enables the signal driver. |
| `macros` | `#[tokio::main]`, `#[tokio::test]`, `select!`, `join!`, `pin!`. |
| `parking_lot` | Use `parking_lot` instead of `std::sync::Mutex` for internal locks. |
| `test-util` | Test utilities: time pausing, `start_paused`, mock clock. |

Feature flags are enforced throughout the codebase with `cfg_*!` macro wrappers (e.g., `cfg_rt!`, `cfg_net!`, `cfg_time!`) defined in `tokio/src/macros/cfg.rs`. These keep compile times low and binary sizes small when features are disabled.

---

## 1.4 How Components Connect

### The Runtime owns Scheduler + Drivers

The `Runtime` struct (in `tokio/src/runtime/runtime.rs`) is the top-level owner:

```rust
pub struct Runtime {
    /// Task scheduler
    scheduler: Scheduler,

    /// Handle to runtime, also contains driver handles
    handle: Handle,

    /// Blocking pool handle, used to signal shutdown
    blocking_pool: BlockingPool,
}
```

The `Scheduler` enum selects the execution model:

```rust
pub(super) enum Scheduler {
    /// Execute all tasks on the current-thread.
    CurrentThread(CurrentThread),

    /// Execute tasks across multiple threads.
    #[cfg(feature = "rt-multi-thread")]
    MultiThread(MultiThread),
}
```

The `Handle` is the user-facing, cloneable reference:

```rust
#[derive(Debug, Clone)]
pub struct Handle {
    pub(crate) inner: scheduler::Handle,
}
```

It can be obtained via `Runtime::handle()` or `Handle::current()` (from within a runtime context). The handle allows spawning tasks, entering the runtime context, and accessing runtime metrics.

### The Driver Stack

The driver subsystem is defined in `tokio/src/runtime/driver.rs`. The `Driver` struct wraps a `TimeDriver`, which in turn wraps the signal and I/O drivers:

```rust
pub(crate) struct Driver {
    inner: TimeDriver,
}

pub(crate) struct Handle {
    pub(crate) io: IoHandle,
    pub(crate) signal: SignalHandle,
    pub(crate) time: TimeHandle,
    pub(crate) clock: Clock,
}
```

Construction follows a bottom-up order in `Driver::new()`:

1. Create the **I/O stack** (mio `Poll` + signal layer) via `create_io_stack()`.
2. Create the **clock** (real or mock, depending on `test-util`).
3. Wrap the I/O stack with the **time driver** via `create_time_driver()`.

When the scheduler has no work, it calls `driver.park()`, which cascades through the time driver to the I/O driver, ultimately blocking on `mio::Poll::poll()`.

---

## 1.5 Runtime Context and Thread-Locals

Tokio uses thread-local storage to track the "current" runtime context. When you call `Runtime::block_on()` or `Handle::enter()`, a guard is set that stores the current `Handle` in a thread-local variable. This is what allows free functions like `tokio::spawn()` and `tokio::time::sleep()` to find the runtime without an explicit handle parameter.

The context system lives in `tokio/src/runtime/context.rs`.

---

## 1.6 Key Source Files

| File | Purpose |
|------|---------|
| `tokio/src/lib.rs` | Crate root. Defines public re-exports and feature-gated module declarations. |
| `tokio/src/runtime/mod.rs` | Runtime module root. Re-exports `Runtime`, `Builder`, `Handle`, and submodules. |
| `tokio/src/runtime/runtime.rs` | `Runtime` struct, `Scheduler` enum, `block_on()`, `enter()`, `shutdown_*()`. |
| `tokio/src/runtime/handle.rs` | `Handle` struct, `Handle::current()`, `Handle::enter()`, `Handle::spawn()`. |
| `tokio/src/runtime/builder.rs` | `Builder` struct and all configuration methods. |
| `tokio/src/runtime/driver.rs` | Driver stack assembly: I/O + signal + time driver composition. |
| `tokio/src/runtime/config.rs` | `Config` struct passed from `Builder` to schedulers. |
| `tokio/src/runtime/context.rs` | Thread-local runtime context management. |
| `tokio/src/macros/cfg.rs` | `cfg_*!` macros for feature-flag gating. |

---

## 1.7 Summary

Tokio is organized as a layered system:

- **Crates** separate concerns (runtime core vs. macros vs. streams vs. test utilities).
- **Feature flags** let users pay only for what they use.
- **The Runtime** owns a Scheduler (current-thread or multi-thread) and a Driver stack (I/O + signal + time).
- **The Handle** is the cloneable, user-facing API for interacting with the runtime.
- **Thread-local context** bridges the gap between free functions (`tokio::spawn`) and the runtime instance.

The following chapters will zoom into each subsystem, starting with the Runtime and Builder in [Chapter 2](02-runtime-and-builder.md).
