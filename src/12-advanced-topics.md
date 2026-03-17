# Chapter 12: Advanced Topics

This chapter covers Tokio's more specialized features: io_uring support, task dumps, concurrency testing with Loom, the metrics system, cooperative scheduling, runtime context management, and performance tuning. These topics are essential for debugging production issues, optimizing throughput, and understanding how Tokio manages fairness at the task level.

---

## 12.1 io_uring Support (Unstable, Linux Only)

Traditional networking in Tokio is **readiness-based**: the runtime asks the OS "is this socket ready?" and then performs the I/O operation. Linux's `io_uring` uses a **completion-based** model: the application submits I/O operations to the kernel and gets notified when they complete.

### Readiness vs Completion Model

![Readiness vs Completion](diagrams/37-readiness-vs-completion.svg)

### Architecture

io_uring uses two shared ring buffers between userspace and the kernel:

![io_uring Ring Buffers](diagrams/38-io-uring-queues.svg)

### Enabling io_uring

io_uring support in Tokio is behind unstable feature flags:

```toml
[dependencies]
tokio = { version = "1", features = ["full"] }

[build]
rustflags = ["--cfg", "tokio_unstable"]
```

The feature is experimental and the API may change. Currently supported operations include:
- File reads and writes
- Socket accept/connect
- Buffer management
- Linked operations

### Advantages

- **Zero-copy**: Buffers are shared between userspace and kernel.
- **Batching**: Multiple operations submitted in a single system call.
- **No context switches for polling**: The kernel drives I/O without waking the application until completion.

### Limitations

- Linux 5.1+ only (recommended 5.10+ for full feature set).
- Buffer ownership model differs from readiness-based I/O (the kernel owns buffers during operations).
- Not all Tokio APIs have io_uring backends yet.

---

## 12.2 Task Dump (Unstable)

Task dumps provide async backtraces for all tasks in the runtime, invaluable for diagnosing stuck or deadlocked async applications.

### Usage

```rust
// Requires: RUSTFLAGS="--cfg tokio_unstable" and `taskdump` feature
use tokio::runtime::Runtime;

let rt = Runtime::new().unwrap();
let handle = rt.handle().clone();

// From another thread (e.g., signal handler)
std::thread::spawn(move || {
    let dump = futures::executor::block_on(handle.dump());
    for (i, task) in dump.tasks().iter().enumerate() {
        let trace = task.trace();
        println!("Task {i}:\n{trace}");
    }
});
```

### Output

A task dump produces backtraces showing where each task is currently suspended:

```
Task 0:
  tokio::time::sleep (tokio/src/time/sleep.rs:200)
  my_app::handler (src/handler.rs:45)
  my_app::main::{{closure}} (src/main.rs:12)

Task 1:
  tokio::sync::mpsc::Receiver::recv (tokio/src/sync/mpsc/bounded.rs:300)
  my_app::worker (src/worker.rs:30)

Task 2:
  tokio::net::TcpListener::accept (tokio/src/net/tcp/listener.rs:150)
  my_app::server (src/server.rs:20)
```

### How It Works

1. The runtime signals all worker threads to pause.
2. Each worker thread walks its current task's stack, collecting async frames.
3. The traces are aggregated and returned as a `Dump` struct.
4. Workers resume normal execution.

### Requirements

- Compile with `RUSTFLAGS="--cfg tokio_unstable"`
- Enable the `taskdump` feature on the `tokio` crate
- Only works with the multi-thread runtime

---

## 12.3 Loom Testing

[Loom](https://github.com/tokio-rs/loom) is a concurrency testing framework that explores all possible thread interleavings to find bugs in lock-free and concurrent code. Tokio uses Loom extensively to verify its own internal synchronization.

### The Problem

Concurrent code may have bugs that only manifest under specific thread schedules. Standard tests might run millions of times without hitting the problematic interleaving.

### How Loom Works

Loom replaces standard concurrency primitives (`AtomicUsize`, `Mutex`, `thread::spawn`) with instrumented versions that:

1. Record every memory access and synchronization operation.
2. Systematically explore all possible orderings.
3. Report data races, deadlocks, and assertion failures with the exact interleaving that caused them.

### Tokio's Loom Integration

Tokio's source code uses a compatibility layer in `tokio/src/loom/`:

```rust
// tokio/src/loom/std/mod.rs
// Under normal compilation, re-exports from std
// Under loom testing, re-exports from loom

#[cfg(not(loom))]
pub(crate) mod sync {
    pub use std::sync::*;
}

#[cfg(loom)]
pub(crate) mod sync {
    pub use loom::sync::*;
}
```

This allows the same source code to run with either real or instrumented primitives.

### Writing a Loom Test

```rust
#[cfg(loom)]
#[test]
fn test_concurrent_counter() {
    loom::model(|| {
        use loom::sync::Arc;
        use loom::sync::atomic::{AtomicUsize, Ordering};
        use loom::thread;

        let counter = Arc::new(AtomicUsize::new(0));

        let threads: Vec<_> = (0..2)
            .map(|_| {
                let counter = counter.clone();
                thread::spawn(move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                })
            })
            .collect();

        for t in threads {
            t.join().unwrap();
        }

        assert_eq!(counter.load(Ordering::SeqCst), 2);
    });
}
```

### Running Loom Tests

```bash
# Run Loom tests for the Tokio crate
RUSTFLAGS="--cfg loom" cargo test --lib
```

Loom tests can be slow because they explore exponentially many interleavings. Tokio limits the scope of each test to keep them tractable.

### What Loom Tests Verify in Tokio

- Task state machine transitions (the atomic state word in `task/state.rs`)
- Work-stealing queue correctness (`runtime/scheduler/multi_thread/queue.rs`)
- mpsc channel internal consistency
- Notify wake/wait ordering
- Semaphore permit accounting

---

## 12.4 Metrics System

Tokio provides runtime metrics for monitoring scheduler health, worker activity, and I/O throughput.

### RuntimeMetrics

```rust
let rt = tokio::runtime::Builder::new_multi_thread()
    .enable_all()
    .build()
    .unwrap();

let metrics = rt.metrics();

// Worker metrics
println!("Workers: {}", metrics.num_workers());
println!("Blocking threads: {}", metrics.num_blocking_threads());
println!("Idle blocking threads: {}", metrics.num_idle_blocking_threads());

// Per-worker metrics
for i in 0..metrics.num_workers() {
    println!("Worker {i}:");
    println!("  Park count: {}", metrics.worker_park_count(i));
    println!("  Steal count: {}", metrics.worker_steal_count(i));
    println!("  Poll count: {}", metrics.worker_poll_count(i));
    println!("  Local queue depth: {}", metrics.worker_local_queue_depth(i));
}

// Global metrics
println!("Remote schedule count: {}", metrics.remote_schedule_count());
println!("Injection queue depth: {}", metrics.injection_queue_depth());
```

### Key Metrics

| Metric | Description | What it tells you |
|--------|-------------|-------------------|
| `num_workers()` | Number of worker threads | Runtime configuration |
| `worker_park_count(i)` | Times worker `i` parked (went idle) | High = underloaded, low = busy |
| `worker_steal_count(i)` | Tasks stolen by worker `i` | High = load imbalance |
| `worker_poll_count(i)` | Tasks polled by worker `i` | Overall throughput indicator |
| `worker_local_queue_depth(i)` | Tasks in worker `i`'s local queue | Instantaneous load |
| `remote_schedule_count()` | Tasks spawned from outside the runtime | Cross-thread spawn overhead |
| `injection_queue_depth()` | Tasks in the global inject queue | Pending work not yet claimed |
| `num_blocking_threads()` | Active blocking pool threads | Blocking workload pressure |

### Histogram Metrics (Unstable)

With the `tokio_unstable` cfg flag, you can access poll duration histograms:

```rust
// Requires RUSTFLAGS="--cfg tokio_unstable"
let rt = tokio::runtime::Builder::new_multi_thread()
    .enable_metrics_poll_time_histogram()
    .metrics_poll_time_histogram_configuration(
        tokio::runtime::HistogramConfiguration::log(
            Duration::from_micros(10),  // min bucket
            Duration::from_secs(1),     // max bucket
            3,                          // precision
        )
    )
    .build()
    .unwrap();
```

### Exporting Metrics

A common pattern is to expose metrics via Prometheus:

```rust
use tokio::runtime::RuntimeMetrics;

async fn export_metrics(metrics: RuntimeMetrics) {
    let mut interval = tokio::time::interval(Duration::from_secs(10));
    loop {
        interval.tick().await;
        for i in 0..metrics.num_workers() {
            gauge!("tokio_worker_poll_count", metrics.worker_poll_count(i) as f64,
                "worker" => i.to_string());
            gauge!("tokio_worker_steal_count", metrics.worker_steal_count(i) as f64,
                "worker" => i.to_string());
        }
        gauge!("tokio_blocking_threads", metrics.num_blocking_threads() as f64);
        gauge!("tokio_injection_queue_depth", metrics.injection_queue_depth() as f64);
    }
}
```

---

## 12.5 Cooperative Scheduling (task::coop)

Tokio uses a cooperative scheduling budget system to prevent any single task from monopolizing a worker thread.

### The Problem

A task that never yields (e.g., a busy loop reading from a channel) can starve other tasks on the same worker. Even though Tokio is cooperative (tasks must yield at `.await` points), a task that constantly finds work at every `.await` might never actually suspend.

### The Budget System

Each task starts with a budget (currently 128 operations). Every Tokio-aware `.await` point (channel recv, I/O read, timer tick, etc.) decrements the budget. When the budget reaches zero, the next operation returns `Pending` even if it could make progress, forcing the task to yield.

![Cooperative Budget](diagrams/39-coop-budget.svg)

### How It Works Internally

```rust
// Simplified from tokio/src/task/coop.rs

thread_local! {
    static BUDGET: Cell<Option<u8>> = Cell::new(None);
}

/// Called by every cooperatively-aware operation
pub fn poll_proceed(cx: &mut Context<'_>) -> Poll<RestoreOnPending> {
    BUDGET.with(|budget| {
        match budget.get() {
            None => Poll::Ready(RestoreOnPending(())), // No budget set (not in runtime)
            Some(0) => {
                cx.waker().wake_by_ref(); // Schedule re-poll
                Poll::Pending              // Force yield
            }
            Some(n) => {
                budget.set(Some(n - 1));
                Poll::Ready(RestoreOnPending(()))
            }
        }
    })
}
```

Every Tokio primitive (mpsc, oneshot, I/O, timers) calls `coop::poll_proceed()` before performing its operation. This is why Tokio's own types participate in cooperative scheduling but third-party primitives do not.

### consume_budget()

Explicitly consume budget in your own async code:

```rust
use tokio::task;

async fn cpu_heavy_loop(data: &[Item]) {
    for chunk in data.chunks(256) {
        process_chunk(chunk);
        // Yield to the scheduler periodically
        task::consume_budget().await;
    }
}
```

`consume_budget()` decrements the budget and yields if exhausted. Use it in CPU-heavy async loops to prevent starvation.

### unconstrained()

Opt out of cooperative scheduling for a specific future:

```rust
use tokio::task;

async fn drain_channel(mut rx: mpsc::Receiver<Event>) -> Vec<Event> {
    let mut events = Vec::new();

    // Process ALL available events without yielding
    task::unconstrained(async {
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
    })
    .await;

    events
}
```

**Use with caution**: `unconstrained()` can cause starvation if the wrapped future takes a long time.

---

## 12.6 Runtime Context and Thread-Locals

### How tokio::spawn() Finds the Runtime

When you call `tokio::spawn()`, it needs to find the current runtime's scheduler. This is done via thread-local storage:

```rust
// Simplified from tokio/src/runtime/context.rs

thread_local! {
    static CONTEXT: RefCell<Option<scheduler::Handle>> = RefCell::new(None);
}

pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    // Look up the current runtime handle from thread-local storage
    CONTEXT.with(|ctx| {
        let handle = ctx.borrow();
        let handle = handle.as_ref().expect("not running in a Tokio runtime");
        handle.spawn(future)
    })
}
```

### The enter() Guard

`runtime.enter()` sets the thread-local context, allowing `tokio::spawn()` to work:

```rust
let rt = tokio::runtime::Runtime::new().unwrap();

// Outside the runtime -- tokio::spawn() would panic
let _guard = rt.enter();
// Now tokio::spawn() works on this thread
tokio::spawn(async { /* ... */ });
// Guard dropped -- context restored
```

`block_on()` calls `enter()` internally. Worker threads set the context when they start. The guard pattern ensures the context is always cleaned up, even on panic.

### Multiple Runtimes

Each thread can only have one active runtime context. Nesting `block_on()` calls will panic:

```rust
let rt1 = tokio::runtime::Runtime::new().unwrap();
let rt2 = tokio::runtime::Runtime::new().unwrap();

rt1.block_on(async {
    // rt2.block_on(async { ... }); // PANIC: cannot nest block_on
    // But this works -- spawn on rt2 from within rt1:
    rt2.spawn(async { /* ... */ });
});
```

### Thread-Local Storage in Async Code

Standard `thread_local!` values are per-OS-thread, not per-task. Since tasks can migrate between worker threads (in the multi-thread runtime), thread-locals may give inconsistent results:

```rust
// WARNING: task may see different values as it migrates between workers
thread_local! {
    static COUNTER: Cell<u32> = Cell::new(0);
}

// For per-task state, use task_local! instead:
tokio::task_local! {
    static TASK_ID: u64;
}

TASK_ID.scope(42, async {
    // TASK_ID is 42 for the duration of this future,
    // regardless of which worker thread runs it
    assert_eq!(TASK_ID.get(), 42);
}).await;
```

---

## 12.7 Performance Tuning

### Worker Thread Count

By default, Tokio spawns one worker thread per CPU core. Tuning this depends on your workload:

```rust
// CPU-bound: match core count (default)
Builder::new_multi_thread()
    .worker_threads(num_cpus::get())
    .build()

// I/O-bound with many concurrent connections: may benefit from more
Builder::new_multi_thread()
    .worker_threads(num_cpus::get() * 2)
    .build()

// Constrained environment (containers):
Builder::new_multi_thread()
    .worker_threads(4)
    .build()
```

### global_queue_interval

Controls how often workers check the global injection queue versus their local queue:

```rust
Builder::new_multi_thread()
    .global_queue_interval(61) // Check global queue every 61 ticks (default)
    .build()
```

- **Lower value**: Workers check the global queue more often. Better latency for tasks spawned from outside the runtime (`spawn()` from non-worker threads).
- **Higher value**: Workers prefer their local queue. Better throughput when most spawning happens within the runtime.

### event_interval

Controls how many task polls occur between I/O driver polls:

```rust
Builder::new_multi_thread()
    .event_interval(61) // Poll I/O driver every 61 task polls (default)
    .build()
```

- **Lower value**: More responsive to new I/O events, but more overhead from frequent syscalls.
- **Higher value**: Better task throughput, but I/O events may be delayed.

For latency-sensitive networking, consider lowering `event_interval`. For batch processing, consider raising it.

### LIFO Slot Optimization

Each worker has a single "LIFO slot" -- the most recently notified task gets placed here instead of the run queue. When the current task yields, the worker picks up the LIFO slot first. This optimization dramatically improves message-passing workloads:

![LIFO Slot Cache Locality](diagrams/40-lifo-cache-locality.svg)

This is automatic and requires no configuration. It is particularly effective for request/response patterns where two tasks ping-pong messages.

### Blocking Pool Tuning

```rust
Builder::new_multi_thread()
    .max_blocking_threads(64)                    // Limit thread creation
    .thread_keep_alive(Duration::from_secs(30))  // Longer keep-alive reduces churn
    .build()
```

### Summary of Tuning Parameters

| Parameter | Default | Effect of Increase | Effect of Decrease |
|-----------|---------|-------------------|-------------------|
| `worker_threads` | CPU cores | More parallelism, more memory | Less parallelism, less overhead |
| `global_queue_interval` | 61 | Better local throughput | Better cross-thread latency |
| `event_interval` | 61 | Better task throughput | Better I/O responsiveness |
| `max_blocking_threads` | 512 | Handle more concurrent blocking | Limit resource usage |
| `thread_keep_alive` | 10s | Less thread churn | Faster resource reclamation |

### Profiling Tips

1. **Use `RuntimeMetrics`** to identify bottlenecks: high steal counts indicate load imbalance, high park counts indicate idle workers.
2. **Task dump** (Section 12.2) to find stuck tasks.
3. **Tokio Console** (`tokio-console` crate) provides a real-time TUI for monitoring tasks, resources, and async operations.
4. **Budget tracking**: If tasks are yielding too often due to coop budget, consider `unconstrained()` for specific hot paths.

---

## 12.8 Key Source Files

| File | Contents |
|------|----------|
| `tokio/src/runtime/io/driver/uring.rs` | io_uring driver integration |
| `tokio/src/runtime/dump.rs` | Task dump collection logic |
| `tokio/src/runtime/metrics/` | RuntimeMetrics, WorkerMetrics, HistogramBuilder |
| `tokio/src/runtime/metrics/runtime.rs` | Public metrics API |
| `tokio/src/runtime/metrics/histogram.rs` | Poll duration histogram |
| `tokio/src/loom/` | Loom compatibility layer for testing |
| `tokio/src/loom/std/` | Real (non-Loom) implementations |
| `tokio/src/loom/mocked.rs` | Loom-backed implementations |
| `tokio/src/task/coop.rs` | Cooperative budget system |
| `tokio/src/runtime/context.rs` | Thread-local runtime context |
| `tokio/src/runtime/builder.rs` | Builder with tuning parameters |
| `tokio/src/runtime/scheduler/multi_thread/worker.rs` | Worker loop, LIFO slot, steal logic |
