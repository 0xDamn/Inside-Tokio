# Chapter 2: Runtime & Builder

This chapter covers the `Runtime` struct, the `Builder` configuration API, and the mechanisms that bootstrap and drive async execution: `block_on()`, `enter()`, and the `Handle`.

---

## 2.1 The Runtime Struct

Defined in `tokio/src/runtime/runtime.rs`, the `Runtime` is the top-level object that owns every runtime resource:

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

### Scheduler Enum

The `scheduler` field selects the execution flavor:

```rust
pub(super) enum Scheduler {
    /// Execute all tasks on the current-thread.
    CurrentThread(CurrentThread),

    /// Execute tasks across multiple threads.
    #[cfg(feature = "rt-multi-thread")]
    MultiThread(MultiThread),
}
```

There are exactly two production variants. The `CurrentThread` scheduler runs all tasks on the thread that calls `block_on()`. The `MultiThread` scheduler spawns a pool of worker threads that cooperatively steal tasks from one another.

### BlockingPool

The `blocking_pool` manages the pool of OS threads used by `spawn_blocking()`. It is shared by both scheduler flavors. The pool lazily spawns threads on demand up to a configurable maximum, then reclaims idle threads after a keep-alive timeout.

---

## 2.2 The Builder

The `Builder` (in `tokio/src/runtime/builder.rs`) provides a fluent API for constructing a `Runtime` with custom configuration. A `Builder` is created with one of two constructors:

```rust
// Multi-threaded work-stealing scheduler (requires `rt-multi-thread` feature)
let rt = Builder::new_multi_thread()
    .worker_threads(4)
    .enable_all()
    .build()
    .unwrap();

// Single-threaded scheduler (requires `rt` feature)
let rt = Builder::new_current_thread()
    .enable_all()
    .build()
    .unwrap();
```

### Builder Fields

The `Builder` struct carries every tunable parameter:

```rust
pub struct Builder {
    kind: Kind,                         // CurrentThread or MultiThread
    enable_io: bool,                    // Whether to enable the I/O driver
    nevents: usize,                     // mio events per poll tick
    enable_time: bool,                  // Whether to enable the time driver
    start_paused: bool,                 // Start with time paused (test-util)
    worker_threads: Option<usize>,      // Number of worker threads (multi-thread only)
    max_blocking_threads: usize,        // Cap on blocking thread pool size
    thread_name: ThreadNameFn,          // Name factory for spawned threads
    thread_stack_size: Option<usize>,   // Stack size for spawned threads
    after_start: Option<Callback>,      // Hook: after each worker thread starts
    before_stop: Option<Callback>,      // Hook: before each worker thread stops
    before_park: Option<Callback>,      // Hook: before a worker parks
    after_unpark: Option<Callback>,     // Hook: after a worker unparks
    before_spawn: Option<TaskCallback>, // Hook: before a task is spawned
    after_termination: Option<TaskCallback>, // Hook: after a task terminates
    keep_alive: Option<Duration>,       // Idle timeout for blocking threads
    global_queue_interval: Option<u32>, // Ticks before checking the global queue
    event_interval: u32,                // Ticks before yielding to the driver
    disable_lifo_slot: bool,            // Disable per-worker LIFO slot (unstable)
    seed_generator: RngSeedGenerator,   // RNG seed for deterministic testing
    metrics_poll_count_histogram_enable: bool,
    metrics_poll_count_histogram: HistogramBuilder,
    timer_flavor: TimerFlavor,
    // ... additional unstable fields
}
```

### Configuration Options Reference

| Method | Default | Description |
|--------|---------|-------------|
| `worker_threads(n)` | `num_cpus` | Number of scheduler worker threads (multi-thread only). |
| `max_blocking_threads(n)` | 512 | Maximum number of threads for `spawn_blocking()`. |
| `thread_name(name)` | `"tokio-runtime-worker"` | Name for spawned threads. Also accepts a closure for indexed names. |
| `thread_stack_size(bytes)` | System default | Stack size for spawned worker and blocking threads. |
| `enable_io()` | Disabled | Enable the I/O driver (required for networking). |
| `enable_time()` | Disabled | Enable the time driver (required for timers). |
| `enable_all()` | -- | Shorthand for `enable_io().enable_time()`. |
| `start_paused(bool)` | `false` | Start with time auto-advance paused (test-util feature). |
| `global_queue_interval(n)` | Scheduler-dependent | How many task polls before checking the global (injector) queue. |
| `event_interval(n)` | 61 | How many task polls before yielding to the I/O + timer drivers. |
| `on_thread_start(f)` | None | Callback invoked when each worker thread starts. |
| `on_thread_stop(f)` | None | Callback invoked before each worker thread exits. |
| `on_thread_park(f)` | None | Callback invoked before a worker parks (goes to sleep). |
| `on_thread_unpark(f)` | None | Callback invoked after a worker unparks (wakes up). |

### Build Process

When `Builder::build()` is called, the builder:

1. Creates the **driver stack** (I/O driver, signal driver, time driver) based on `enable_io` and `enable_time`.
2. Creates the **blocking pool** with the configured thread limits and hooks.
3. Creates the **scheduler** (`CurrentThread` or `MultiThread`) and passes it the driver and a `Config` struct.
4. Wraps everything in a `Runtime` and returns it.

---

## 2.3 How `block_on()` Works

`Runtime::block_on()` is the bridge between synchronous and asynchronous code. It takes a `Future` and runs it to completion on the current thread:

```rust
let rt = Runtime::new().unwrap();
let result = rt.block_on(async {
    // This runs inside the runtime.
    tokio::time::sleep(Duration::from_secs(1)).await;
    42
});
assert_eq!(result, 42);
```

### Under the hood

1. **Enter the runtime context.** `block_on` sets a thread-local variable (`context::SetCurrentGuard`) so that `tokio::spawn()`, `Handle::current()`, and friends work inside the future.
2. **Delegate to the scheduler.** For `CurrentThread`, the current thread becomes the executor -- it polls the provided future and any spawned tasks in a loop. For `MultiThread`, the worker threads are already running; `block_on` parks the calling thread and waits for the provided future to complete.
3. **Drive the I/O and timer subsystems.** Each time the scheduler has no ready tasks, it calls `driver.park()`, which blocks on `mio::Poll::poll()` until an I/O event or timer fires.
4. **Return the output.** Once the provided future resolves, `block_on` returns its output value.

### Important constraints

- You cannot call `block_on` from within an async context (it will panic to prevent deadlocks).
- `block_on` blocks the calling OS thread until the future completes.
- For `MultiThread`, the calling thread does **not** become a worker -- it only waits for the root future.

---

## 2.4 `Runtime::enter()` and Runtime Context

`Runtime::enter()` sets the runtime as the "current" runtime on the calling thread without blocking:

```rust
let rt = Runtime::new().unwrap();

// Set the runtime context on this thread.
let _guard = rt.enter();

// Now tokio::spawn() works even though we haven't called block_on().
let handle = tokio::spawn(async { 1 + 1 });
```

This is useful when you need to construct types that require a runtime context (e.g., `TcpStream`, `Sleep`) or when you want to spawn tasks from a synchronous context.

The returned `EnterGuard` resets the thread-local context when dropped:

```rust
pub struct EnterGuard<'a> {
    _guard: context::SetCurrentGuard,
    _handle_lifetime: PhantomData<&'a Handle>,
}
```

Guards **must** be dropped in the reverse order they were acquired (LIFO). Dropping them out of order will panic.

---

## 2.5 The Handle

`Handle` is a lightweight, cloneable reference to a running runtime:

```rust
#[derive(Debug, Clone)]
pub struct Handle {
    pub(crate) inner: scheduler::Handle,
}
```

### Obtaining a Handle

```rust
// From a Runtime reference:
let handle = rt.handle().clone();

// From within a runtime context:
let handle = Handle::current();
```

### What you can do with a Handle

| Method | Description |
|--------|-------------|
| `handle.spawn(future)` | Spawn a new async task on the runtime. Returns a `JoinHandle`. |
| `handle.spawn_blocking(closure)` | Spawn a blocking closure on the blocking thread pool. |
| `handle.block_on(future)` | Run a future to completion (same as `Runtime::block_on`). |
| `handle.enter()` | Enter the runtime context on the current thread. |
| `handle.runtime_flavor()` | Returns `RuntimeFlavor::CurrentThread` or `RuntimeFlavor::MultiThread`. |
| `handle.metrics()` | Access runtime metrics (unstable). |

### Handle vs Arc\<Runtime\>

Both allow sharing access to the runtime. The difference is lifetime semantics:

- **`Handle`** does not keep the runtime alive. If the `Runtime` is dropped, spawned tasks are cancelled.
- **`Arc<Runtime>`** prevents the runtime from being dropped (and therefore shut down) as long as any `Arc` clone exists.

---

## 2.6 Runtime Shutdown

When the `Runtime` is dropped, it initiates a graceful shutdown:

1. All spawned tasks are notified to cancel.
2. The scheduler drains remaining tasks, dropping futures that have not completed.
3. The blocking pool waits for in-flight `spawn_blocking` tasks to finish.
4. The I/O driver is shut down, invalidating any outstanding I/O resources.

The `Drop` implementation waits **indefinitely** for shutdown to complete. For bounded shutdown:

```rust
// Drop with a timeout -- leaks threads/tasks if they don't stop in time.
rt.shutdown_timeout(Duration::from_secs(5));

// Non-blocking drop -- leaks everything immediately.
rt.shutdown_background();
```

---

## 2.7 Config Struct

The `Builder` distills its configuration into a `Config` struct (in `tokio/src/runtime/config.rs`) that is passed to the scheduler:

```rust
pub(crate) struct Config {
    pub(crate) global_queue_interval: Option<u32>,
    pub(crate) event_interval: u32,
    pub(crate) before_park: Option<Callback>,
    pub(crate) after_unpark: Option<Callback>,
    pub(crate) before_spawn: Option<TaskCallback>,
    pub(crate) after_termination: Option<TaskCallback>,
    pub(crate) disable_lifo_slot: bool,
    pub(crate) seed_generator: RngSeedGenerator,
    pub(crate) metrics_poll_count_histogram: Option<HistogramBuilder>,
}
```

This struct is an internal implementation detail -- users never interact with it directly.

---

## 2.8 Putting It All Together

Here is a complete example demonstrating builder configuration, spawning, and shutdown:

```rust
use tokio::runtime::Builder;
use std::time::Duration;

fn main() {
    let rt = Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("my-worker")
        .thread_stack_size(3 * 1024 * 1024)
        .max_blocking_threads(16)
        .enable_all()
        .on_thread_start(|| {
            println!("worker thread started");
        })
        .on_thread_stop(|| {
            println!("worker thread stopping");
        })
        .global_queue_interval(31)
        .event_interval(61)
        .build()
        .expect("failed to build runtime");

    // Use the runtime
    rt.block_on(async {
        let handle = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            "hello from a spawned task"
        });

        let result = handle.await.unwrap();
        println!("{result}");
    });

    // Explicit shutdown with timeout
    rt.shutdown_timeout(Duration::from_secs(5));
}
```

---

## 2.9 Key Source Files

| File | Purpose |
|------|---------|
| `tokio/src/runtime/runtime.rs` | `Runtime` struct, `Scheduler` enum, `block_on()`, `enter()`, `shutdown_*()`. |
| `tokio/src/runtime/builder.rs` | `Builder` struct and all configuration methods. |
| `tokio/src/runtime/handle.rs` | `Handle` struct, `Handle::current()`, `Handle::enter()`, `Handle::spawn()`. |
| `tokio/src/runtime/config.rs` | `Config` struct passed from the builder to schedulers. |
| `tokio/src/runtime/context.rs` | Thread-local runtime context (`CONTEXT` thread-local, `SetCurrentGuard`). |
| `tokio/src/runtime/blocking/pool.rs` | `BlockingPool` implementation. |

---

Next: [Chapter 3 -- Task System](03-task-system.md)
