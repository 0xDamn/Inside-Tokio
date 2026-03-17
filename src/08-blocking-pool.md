# Chapter 8: Blocking Thread Pool

The Tokio runtime is designed around non-blocking, cooperative async execution. But real-world applications often need to run blocking or CPU-bound code -- database drivers that use synchronous I/O, compression libraries, file system operations, or heavy computation. The blocking thread pool exists to handle these workloads without stalling the async worker threads.

---

## 8.1 Purpose

Async worker threads must never block. If a worker thread blocks on a synchronous operation, it cannot poll other tasks, and the entire scheduler degrades. A single blocked worker in a 4-thread pool reduces throughput by 25%.

The blocking pool is a separate, dynamically-sized pool of OS threads dedicated to running blocking work. Tasks submitted to this pool do not interfere with async task scheduling.

```rust
// Bad: blocking on a worker thread
tokio::spawn(async {
    // This blocks the entire worker thread!
    let data = std::fs::read_to_string("big_file.txt").unwrap();
    process(data);
});

// Good: offload to the blocking pool
tokio::spawn(async {
    let data = tokio::task::spawn_blocking(|| {
        std::fs::read_to_string("big_file.txt").unwrap()
    })
    .await
    .unwrap();
    process(data);
});
```

---

## 8.2 Architecture

The blocking pool is defined in `tokio/src/runtime/blocking/pool.rs`. It is owned by the `Runtime` struct and shared by both scheduler flavors (current-thread and multi-thread).

### Key Parameters

| Parameter | Default | Builder Method |
|-----------|---------|---------------|
| Max threads | 512 | `max_blocking_threads(n)` |
| Keep-alive timeout | 10 seconds | `thread_keep_alive(duration)` |
| Thread name | "tokio-runtime-worker" | `thread_name(name)` |
| Thread stack size | System default | `thread_stack_size(size)` |

### Design Characteristics

- **On-demand creation**: Threads are not pre-spawned. A new OS thread is created only when a blocking task arrives and no idle thread is available.
- **Bounded growth**: The pool will never exceed `max_blocking_threads`. If the limit is reached and all threads are busy, `spawn_blocking()` will queue the task until a thread becomes available.
- **Idle reclamation**: After completing a task, a thread waits for the next task up to `keep_alive` duration. If no task arrives, the thread exits.

### Internal Data Structures

```rust
struct Inner {
    /// Shared state behind a Mutex
    shared: Mutex<Shared>,

    /// Condition variable for waking idle threads
    condvar: Condvar,

    /// Thread spawn configuration
    thread_name: ThreadNameFn,
    stack_size: Option<usize>,

    /// Metrics
    after_start: Option<Callback>,
    before_stop: Option<Callback>,
}

struct Shared {
    /// Task queue
    queue: VecDeque<Task>,

    /// Number of idle threads waiting on condvar
    num_idle: u32,

    /// Total number of spawned threads (active + idle)
    num_th: u32,

    /// Maximum allowed threads
    max_th: usize,

    /// Shutdown flag
    shutdown: bool,

    /// Tx end of shutdown channel
    shutdown_tx: shutdown::Sender,

    /// Thread ID of the last spawned thread (for join chain)
    last_exiting_thread: Option<JoinHandle<()>>,

    /// Keep-alive timeout for idle threads
    keep_alive: Duration,
}
```

---

## 8.3 spawn_blocking()

The primary API for submitting work to the blocking pool:

```rust
pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    // Implementation delegates to the runtime handle
}
```

The function:
1. Wraps the closure in a `Task` with a `JoinHandle` for the caller.
2. Acquires the shared `Mutex`.
3. Pushes the task onto the `VecDeque`.
4. If there are idle threads, signals the `Condvar` to wake one.
5. If no idle threads and `num_th < max_th`, spawns a new OS thread.
6. Returns the `JoinHandle<R>`.

### Usage Examples

```rust
// CPU-bound computation
let handle = tokio::task::spawn_blocking(|| {
    compute_expensive_hash(data)
});
let result = handle.await?;

// Synchronous database query
let rows = tokio::task::spawn_blocking(move || {
    let conn = db_pool.get()?;
    conn.query("SELECT * FROM users WHERE active = true", &[])
}).await??;

// File I/O (this is what tokio::fs does internally)
let contents = tokio::task::spawn_blocking(move || {
    std::fs::read(path)
}).await??;
```

---

## 8.4 spawn_mandatory_blocking()

During runtime shutdown, regular blocking tasks may be dropped without execution. For tasks that *must* run (e.g., flushing buffers, cleanup), `spawn_mandatory_blocking()` provides a stronger guarantee:

```rust
pub fn spawn_mandatory_blocking<F, R>(&self, f: F) -> Option<JoinHandle<R>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
```

Returns `None` if the runtime has already fully shut down. Otherwise, the task is guaranteed to execute even during the shutdown sequence. This is an internal API used primarily by Tokio's own subsystems (e.g., the file system module).

---

## 8.5 How It Works: Thread Lifecycle

Each thread in the blocking pool follows this lifecycle:

![Blocking Thread Lifecycle](diagrams/34-blocking-thread-lifecycle.svg)

The core loop in pseudocode:

```rust
fn run(shared: Arc<Inner>) {
    loop {
        let task = {
            let mut lock = shared.shared.lock();
            // Try to pop a task
            match lock.queue.pop_front() {
                Some(task) => task,
                None => {
                    // No task available -- wait
                    lock.num_idle += 1;
                    let result = shared.condvar.wait_timeout(lock, lock.keep_alive);
                    lock = result.0;
                    lock.num_idle -= 1;

                    match lock.queue.pop_front() {
                        Some(task) => task,
                        None => {
                            // Timed out or shutdown -- exit thread
                            lock.num_th -= 1;
                            break;
                        }
                    }
                }
            }
        };
        // Run the task outside the lock
        task.run();
    }
}
```

Key points:
- The `Mutex` is held only for queue operations, never during task execution.
- `Condvar::wait_timeout` is used with the keep-alive duration.
- When the thread exits, it decrements `num_th` so the pool can spawn replacements later.

---

## 8.6 block_in_place()

Sometimes you are already inside an async context and need to run a short blocking operation without the overhead of spawning a new OS thread. `block_in_place()` converts the current worker thread into a blocking context:

```rust
pub fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    // 1. Move the current worker's task queue to another worker
    // 2. Run the closure (blocking is now safe)
    // 3. Restore the worker context
}
```

### How It Works

1. The current async worker thread signals to the scheduler that it is about to block.
2. The scheduler moves the worker's local run queue and LIFO slot to another worker (or the inject queue).
3. The closure executes -- the thread is free to block.
4. When the closure completes, the thread re-enters the async worker loop.

### Usage

```rust
use tokio::task;

async fn handler(request: Request) -> Response {
    // Short blocking operation -- avoid spawn_blocking overhead
    let hash = task::block_in_place(|| {
        argon2::hash_password(request.password.as_bytes())
    });

    // Back in async context
    save_to_db(hash).await
}
```

### When to Use

| Scenario | Recommendation |
|----------|---------------|
| Long-running blocking (>1ms) | `spawn_blocking()` |
| Short blocking in hot path | `block_in_place()` |
| Current-thread runtime | Neither -- use `spawn_blocking()` only |
| Need result immediately | `block_in_place()` |
| Fire-and-forget blocking | `spawn_blocking()` |

**Important**: `block_in_place()` is only available on the multi-thread runtime. Calling it on the current-thread runtime will panic.

---

## 8.7 Shutdown Sequence

When the `Runtime` is dropped, the blocking pool shuts down in an orderly fashion:

1. **Close the queue**: Set the `shutdown` flag in `Shared`. No new non-mandatory tasks are accepted.
2. **Signal all waiters**: Broadcast on the `Condvar` to wake every idle thread.
3. **Drain pending tasks**: Non-mandatory tasks still in the queue are dropped without execution.
4. **Mandatory tasks complete**: Threads that are running mandatory tasks finish their work.
5. **Join chain**: Each exiting thread joins (waits for) the previously exiting thread via `last_exiting_thread`. This creates a sequential chain that guarantees all threads have exited before `shutdown_rx` resolves.
6. **Await completion**: The shutdown receiver (`shutdown_rx`) signals that all blocking threads have terminated.

```rust
impl Drop for BlockingPool {
    fn drop(&mut self) {
        let mut shared = self.inner.shared.lock();
        shared.shutdown = true;
        shared.queue.clear();  // Drop non-mandatory tasks
        self.inner.condvar.notify_all();
        drop(shared);

        // Wait for all threads to exit
        self.shutdown_rx.wait();
    }
}
```

The join chain pattern is noteworthy: rather than storing handles to all threads, each thread stores a handle to the *previous* thread that exited. The last thread to exit joins all predecessors transitively.

---

## 8.8 Integration with tokio::fs

Every function in `tokio::fs` is a thin wrapper around `spawn_blocking()`:

```rust
// tokio/src/fs/read.rs (simplified)
pub async fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    let path = path.as_ref().to_owned();
    spawn_blocking(move || std::fs::read(path))
        .await
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?
}
```

This means:
- `tokio::fs::read()`, `tokio::fs::write()`, `tokio::fs::metadata()`, etc. all consume a blocking thread.
- Heavy file I/O can exhaust the blocking pool if `max_blocking_threads` is too low.
- For high-throughput file I/O, consider increasing the limit or using dedicated I/O libraries.

---

## 8.9 Performance Considerations

### Thread Creation Cost

Each `spawn_blocking()` call may create a new OS thread (~10-50us on Linux). Threads are reused when possible, but bursty workloads can cause many threads to be spawned simultaneously.

```rust
// Problematic: spawns up to 10,000 blocking threads
let handles: Vec<_> = (0..10_000)
    .map(|i| tokio::task::spawn_blocking(move || compute(i)))
    .collect();

// Better: use a semaphore to limit concurrency
let semaphore = Arc::new(Semaphore::new(64));
let handles: Vec<_> = (0..10_000)
    .map(|i| {
        let sem = semaphore.clone();
        tokio::spawn(async move {
            let _permit = sem.acquire().await.unwrap();
            tokio::task::spawn_blocking(move || compute(i)).await
        })
    })
    .collect();
```

### Guidelines

1. **Prefer async alternatives**: Use `tokio::fs` over `std::fs`, but remember that `tokio::fs` itself uses `spawn_blocking`. For truly async file I/O, consider `io_uring` (see Chapter 12).
2. **Don't block the blocking pool**: Avoid unbounded parallelism. Use semaphores or bounded channels to limit concurrent blocking tasks.
3. **Tune `max_blocking_threads`**: The default of 512 is generous. If your workload is I/O-bound with many concurrent blocking operations, you may need more. If your workload is CPU-bound, you likely want fewer (matching CPU cores).
4. **Monitor with metrics**: Use `RuntimeMetrics` to track blocking thread creation and idle counts.
5. **Use `block_in_place` judiciously**: It avoids thread creation overhead but temporarily removes a worker from the async pool.

---

## 8.10 Key Source Files

| File | Contents |
|------|----------|
| `tokio/src/runtime/blocking/pool.rs` | `BlockingPool`, `Spawner`, thread lifecycle, queue management |
| `tokio/src/runtime/blocking/task.rs` | `BlockingTask` wrapper that adapts `FnOnce` to the task system |
| `tokio/src/runtime/blocking/schedule.rs` | `BlockingSchedule` -- the scheduler interface for blocking tasks |
| `tokio/src/runtime/blocking/shutdown.rs` | Shutdown signaling: `Sender` / `Receiver` pair |
| `tokio/src/runtime/blocking/mod.rs` | Module re-exports and `spawn_blocking()` entry point |
| `tokio/src/task/blocking.rs` | Public `spawn_blocking()` and `block_in_place()` APIs |
