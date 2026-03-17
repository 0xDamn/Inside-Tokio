# Chapter 4: Current-Thread Scheduler

The current-thread scheduler is Tokio's single-threaded runtime. It runs all
tasks and drivers on the thread that calls `block_on()`, making it ideal for
lightweight applications, CLI tools, embedded contexts, and scenarios requiring
`!Send` futures.

## When to Use

Choose the current-thread scheduler when:

- Your application is inherently single-threaded
- You need to spawn `!Send` futures (via `LocalSet` or `LocalRuntime`)
- You want lower overhead and memory usage
- You are writing tests or prototyping
- You are running in a constrained environment (e.g., WASM)

```rust
// Option 1: macro attribute
#[tokio::main(flavor = "current_thread")]
async fn main() {
    println!("Running on a single thread");
}

// Option 2: builder API
fn main() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        println!("Running on a single thread");
    });
}
```

## Architecture Overview

![Current-Thread Scheduler Architecture](diagrams/12-current-thread-arch.svg)

The scheduler has two main components:

1. **`CurrentThread`** -- holds the `AtomicCell<Core>` (a lock-free option cell)
   and a `Notify` for coordinating multiple `block_on` callers.
2. **`Shared`** -- contains the inject queue for remote task submission and the
   `OwnedTasks` collection tracking all live tasks.

### The Core

The `Core` struct is the scheduler's mutable state -- only one thread at a time
may hold it:

```
Core {
    tasks:    VecDeque<Notified>,  // Local run queue
    tick:     u32,                  // Monotonic counter for maintenance
    driver:   Option<Driver>,      // I/O + timer driver
    metrics:  MetricsBatch,        // Per-worker stats
    global_queue_interval: u32,    // How often to check inject queue
}
```

The `VecDeque` starts with a capacity of 64 and grows dynamically as needed.
This is different from the multi-thread scheduler's fixed-size 256-slot ring
buffer -- a single-threaded runtime doesn't need the lock-free guarantees of a
fixed array.

## The Event Loop

When you call `runtime.block_on(future)`, the following loop executes:

![Event Loop Flow](diagrams/13-event-loop-flow.svg)

Here is a simplified view of the core task-selection logic from the source:

```rust
fn next_task(&mut self, handle: &Handle) -> Option<Notified> {
    if self.tick % self.global_queue_interval == 0 {
        // Periodically prioritize the inject queue to prevent starvation
        handle.next_remote_task()
            .or_else(|| self.next_local_task(handle))
    } else {
        // Normally, drain local tasks first (they are cheaper to access)
        self.next_local_task(handle)
            .or_else(|| handle.next_remote_task())
    }
}
```

The `global_queue_interval` defaults to 31, meaning every 31st tick the
scheduler drains a task from the remote inject queue first. This prevents
tasks spawned from other threads from being starved by a busy local queue.

## Multi-`block_on` Support

A unique feature of the current-thread runtime is that multiple threads can
call `block_on()` concurrently on the **same runtime handle**. Only one thread
runs the scheduler at a time:

![Multi-block_on Support](diagrams/14-multi-block-on.svg)

When a thread cannot acquire the Core, it enters a select-like loop:
- If the `Notify` fires (Core became available), it loops back to try taking
  the Core.
- If its own future completes (polled inline), it returns the result
  immediately without ever needing the Core.

This design is used internally by functions like `runtime.block_on()` when
called from multiple contexts.

## Context Switching with the Defer System

The `Defer` mechanism supports `tokio::task::yield_now()`. When a task yields,
its waker is stored in the `Defer` list rather than being immediately
re-queued. Deferred wakers are drained at specific points in the event loop:

1. After returning from driver park
2. Before checking for pending work

```rust
pub(crate) fn defer(&self, waker: &Waker) {
    self.defer.defer(waker);
}
```

This ensures that yielded tasks don't starve I/O processing -- they are
re-scheduled only after the driver has had a chance to poll for events.

## LocalSet: Spawning `!Send` Futures

`LocalSet` allows spawning futures that are not `Send` -- they can hold
`Rc`, `Cell`, and other non-thread-safe types:

```rust
use tokio::task::LocalSet;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let local = LocalSet::new();

    local.spawn_local(async {
        // This future is !Send -- it can use Rc, Cell, etc.
        let data = std::rc::Rc::new(42);
        println!("Local task: {}", data);
    });

    // Run the LocalSet to completion
    local.await;
}
```

`LocalSet` maintains its own task queue and hooks into the current-thread
scheduler's polling loop. Tasks spawned via `spawn_local` are guaranteed to
run on the thread that owns the `LocalSet`.

With `LocalRuntime` (introduced more recently), you can also use
`tokio::spawn_local()` directly without an explicit `LocalSet`:

```rust
let rt = tokio::runtime::LocalRuntime::new().unwrap();
rt.block_on(async {
    tokio::spawn_local(async {
        // !Send future runs here
    }).await.unwrap();
});
```

## Task Scheduling: Local vs. Remote

Tasks reach the scheduler through two paths:

### Local Path (same thread)
When a task is spawned or woken from within the runtime thread, it goes to
the `Core`'s `VecDeque` via `push_task()`:

```rust
fn push_task(&mut self, handle: &Handle, task: Notified) {
    self.tasks.push_back(task);
    self.metrics.inc_local_schedule_count();
}
```

### Remote Path (other threads)
When a task is spawned or woken from a different thread (e.g., from a
`tokio::spawn` called on a background thread), it goes to the shared
`Inject` queue:

```rust
// From the Schedule trait implementation
fn schedule(&self, task: Notified) {
    // If we are on the runtime thread and have the context, push locally.
    // Otherwise, push to the inject queue.
    // ...
    self.shared.inject.push(task);
    self.driver.unpark();  // Wake the parked driver
}
```

The inject queue is a thread-safe structure protected by synchronization
primitives, so any thread can push to it.

## Driver Integration

The current-thread scheduler owns a single `Driver` instance that combines
I/O polling (via mio) and timer management. The driver is stored inside the
`Core` and is extracted during parking:

![Driver Integration](diagrams/15-driver-integration.svg)

The driver is temporarily removed from `Core` during parking to satisfy
Rust's borrow checker -- the core must be accessible via thread-local
storage while the driver is running, but the driver is part of the core.

```rust
fn park(&self, mut core: Box<Core>, handle: &Handle) -> Box<Core> {
    let mut driver = core.driver.take().expect("driver missing");
    // ... before_park hook ...
    core = self.park_internal(core, handle, &mut driver, None);
    // ... after_unpark hook ...
    core.driver = Some(driver);
    core
}
```

## Comparison with Multi-Thread Scheduler

| Aspect | Current-Thread | Multi-Thread |
|---|---|---|
| Threads | 1 (caller thread) | N worker threads |
| Task queue | `VecDeque` (growable) | 256-slot fixed ring buffer |
| Work stealing | None | Yes, between workers |
| `!Send` futures | Supported (LocalSet) | Not supported |
| LIFO slot | None | Yes (cache locality) |
| Overhead | Lower | Higher |
| Throughput | Lower (single core) | Higher (multi-core) |
| Latency | Can be lower for simple workloads | Better under load |
| `block_in_place` | Not supported | Supported |

## Shutdown

Shutdown follows a clean sequence:

1. `close_and_shutdown_all()` is called on `OwnedTasks`, which cancels all
   tasks and prevents new ones from being spawned.
2. The local `VecDeque` is drained and all remaining tasks are dropped.
3. The inject queue is closed and drained.
4. Final metrics are submitted.
5. The resource drivers (I/O, timers) are shut down.

```rust
fn shutdown2(mut core: Box<Core>, handle: &Handle) -> Box<Core> {
    handle.shared.owned.close_and_shutdown_all(0);

    while let Some(task) = core.next_local_task(handle) {
        drop(task);
    }

    handle.shared.inject.close();

    while let Some(task) = handle.shared.inject.pop() {
        drop(task);
    }

    if let Some(driver) = core.driver.as_mut() {
        driver.shutdown(&handle.driver);
    }

    core
}
```

## Key Source Files

| File | Purpose |
|---|---|
| `tokio/src/runtime/scheduler/current_thread/mod.rs` | Core scheduler implementation |
| `tokio/src/runtime/scheduler/inject/shared.rs` | Shared inject queue |
| `tokio/src/runtime/scheduler/defer.rs` | Deferred waker system |
| `tokio/src/task/local.rs` | `LocalSet` implementation |
| `tokio/src/runtime/context.rs` | Thread-local runtime context |
| `tokio/src/util/atomic_cell.rs` | `AtomicCell` used for Core handoff |
