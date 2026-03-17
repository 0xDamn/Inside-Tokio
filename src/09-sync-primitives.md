# Chapter 9: Synchronization Primitives

Async code introduces unique synchronization challenges. You cannot hold a standard mutex across an `.await` point (the future might resume on a different thread), and you need channels that integrate with the async task system. Tokio provides a comprehensive set of synchronization primitives designed specifically for async Rust.

![Sync Primitives](diagrams/06-sync-primitives.svg)

---

## 9.1 Channel Types Overview

Tokio provides four channel types, each optimized for a specific communication pattern:

| Type | Producers | Consumers | Buffering | Use Case |
|------|-----------|-----------|-----------|----------|
| **mpsc** | Many | One | Bounded/Unbounded | Work distribution, command queues |
| **oneshot** | One | One | Single value | Request/response, completion signals |
| **broadcast** | Many | Many | Ring buffer | Pub/sub, fan-out notifications |
| **watch** | One | Many | Latest value only | Config updates, state observation |

### Choosing the Right Channel

![Channel Type Decision](diagrams/35-channel-decision.svg)

---

## 9.2 mpsc Channel

The multi-producer, single-consumer channel is the workhorse of async communication. It comes in two flavors: bounded and unbounded.

### Bounded Channel

```rust
use tokio::sync::mpsc;

// Create a channel with capacity for 32 messages
let (tx, mut rx) = mpsc::channel::<String>(32);

// Spawn a producer
let tx2 = tx.clone(); // Senders are cloneable
tokio::spawn(async move {
    tx2.send("hello from task 2".to_string()).await.unwrap();
});

// Send from the original sender
tx.send("hello from task 1".to_string()).await.unwrap();

// Receive messages
while let Some(msg) = rx.recv().await {
    println!("Received: {msg}");
}
```

**Backpressure**: When the buffer is full, `send().await` suspends the sender until space is available. This is critical for preventing unbounded memory growth.

```rust
let (tx, mut rx) = mpsc::channel(1); // Capacity of 1

tokio::spawn(async move {
    for i in 0..100 {
        // This will block when the buffer is full,
        // naturally rate-limiting the producer
        tx.send(i).await.unwrap();
        println!("Sent {i}");
    }
});

// Slow consumer
while let Some(val) = rx.recv().await {
    tokio::time::sleep(Duration::from_millis(100)).await;
    println!("Received {val}");
}
```

### Unbounded Channel

```rust
use tokio::sync::mpsc;

let (tx, mut rx) = mpsc::unbounded_channel::<i32>();

// send() is synchronous -- never blocks
tx.send(42).unwrap();

let val = rx.recv().await; // Some(42)
```

The unbounded channel's `send()` method is not async -- it always succeeds immediately (unless the receiver is dropped). Use with caution: without backpressure, a fast producer can consume unbounded memory.

### Internal Structure

The mpsc channel uses a list-based queue with block allocation:

- Messages are stored in fixed-size blocks (currently 32 slots per block).
- Blocks are allocated as needed and linked together.
- The sender and receiver share atomic pointers to the current read and write positions.
- A semaphore (for bounded channels) tracks available capacity.

### WeakSender

`WeakSender` is a non-owning handle that does not prevent the channel from closing:

```rust
let (tx, rx) = mpsc::channel::<i32>(10);
let weak = tx.downgrade();

drop(tx); // Channel closes -- no strong senders remain

// Attempting to upgrade after all strong senders are gone
assert!(weak.upgrade().is_none());
```

This is useful for breaking reference cycles when a task needs to send messages to its own channel.

### Key Methods

| Method | Behavior |
|--------|----------|
| `tx.send(value).await` | Send, wait if buffer full (bounded only) |
| `tx.try_send(value)` | Send immediately, error if full |
| `tx.send_timeout(value, dur).await` | Send with timeout |
| `tx.reserve().await` | Reserve a slot, returns `Permit` |
| `tx.capacity()` | Current available capacity |
| `tx.is_closed()` | Whether receiver has been dropped |
| `rx.recv().await` | Receive next message, `None` if closed |
| `rx.try_recv()` | Non-blocking receive |
| `rx.close()` | Prevent further sends |

---

## 9.3 oneshot Channel

A single-use channel for sending exactly one value from one producer to one consumer.

```rust
use tokio::sync::oneshot;

let (tx, rx) = oneshot::channel::<String>();

tokio::spawn(async move {
    tx.send("result".to_string()).unwrap();
});

let result = rx.await.unwrap();
```

### Request/Response Pattern

The most common use of oneshot is embedding a response channel in a request:

```rust
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
enum Command {
    Get {
        key: String,
        resp: oneshot::Sender<Option<String>>,
    },
    Set {
        key: String,
        value: String,
        resp: oneshot::Sender<()>,
    },
}

// Actor task that owns the state
async fn actor(mut rx: mpsc::Receiver<Command>) {
    let mut state = std::collections::HashMap::new();

    while let Some(cmd) = rx.recv().await {
        match cmd {
            Command::Get { key, resp } => {
                let value = state.get(&key).cloned();
                let _ = resp.send(value);
            }
            Command::Set { key, value, resp } => {
                state.insert(key, value);
                let _ = resp.send(());
            }
        }
    }
}

// Client code
async fn get_value(tx: &mpsc::Sender<Command>, key: String) -> Option<String> {
    let (resp_tx, resp_rx) = oneshot::channel();
    tx.send(Command::Get { key, resp: resp_tx }).await.unwrap();
    resp_rx.await.unwrap()
}
```

### Cancellation Detection

The sender can detect if the receiver has been dropped:

```rust
let (tx, rx) = oneshot::channel::<()>();

drop(rx);

// tx.send() returns Err if receiver is gone
assert!(tx.send(()).is_err());

// Or poll for closure
// tx.closed().await -- resolves when receiver is dropped
```

---

## 9.4 broadcast Channel

A multi-producer, multi-consumer channel where every receiver sees every message. Backed by a fixed-size ring buffer.

```rust
use tokio::sync::broadcast;

let (tx, mut rx1) = broadcast::channel::<String>(16);
let mut rx2 = tx.subscribe(); // Create additional receivers

tx.send("hello".to_string()).unwrap();

assert_eq!(rx1.recv().await.unwrap(), "hello");
assert_eq!(rx2.recv().await.unwrap(), "hello");
```

### Ring Buffer Behavior

The channel uses a ring buffer of the specified capacity. When the buffer is full, the oldest message is overwritten. Slow receivers that fall behind receive a `RecvError::Lagged(n)` error indicating how many messages they missed:

```rust
let (tx, mut rx) = broadcast::channel(2);

tx.send(1).unwrap();
tx.send(2).unwrap();
tx.send(3).unwrap(); // Overwrites message 1

match rx.recv().await {
    Err(broadcast::error::RecvError::Lagged(n)) => {
        println!("Missed {n} messages");
        // n == 1 (message "1" was lost)
    }
    Ok(val) => println!("Got {val}"), // Will get 2 next
    _ => {}
}
```

### Common Use Cases

- **Shutdown signal**: Broadcast a shutdown event to all tasks.
- **Configuration updates**: Distribute config changes to all handlers.
- **Event bus**: Fan-out domain events to multiple subscribers.

```rust
// Graceful shutdown pattern
let (shutdown_tx, _) = broadcast::channel::<()>(1);

for i in 0..10 {
    let mut shutdown_rx = shutdown_tx.subscribe();
    tokio::spawn(async move {
        tokio::select! {
            _ = do_work(i) => {}
            _ = shutdown_rx.recv() => {
                println!("Worker {i} shutting down");
            }
        }
    });
}

// Trigger shutdown
drop(shutdown_tx); // All recv() calls will return RecvError::Closed
```

---

## 9.5 watch Channel

A single-producer, multi-consumer channel that only retains the *latest* value. Receivers can observe the current state and be notified of changes.

```rust
use tokio::sync::watch;

let (tx, mut rx) = watch::channel("initial config");

// Read the current value
println!("Current: {}", *rx.borrow());

// Wait for changes
tokio::spawn(async move {
    while rx.changed().await.is_ok() {
        println!("Config updated: {}", *rx.borrow());
    }
});

tx.send("new config").unwrap();
```

### Key Semantics

- **Latest value only**: Intermediate values may be skipped if the sender updates faster than the receiver reads.
- **`changed().await`**: Returns `Ok(())` when the value has been updated since the last call to `borrow()` or `changed()`. Returns `Err` when the sender is dropped.
- **`borrow()`**: Returns a `Ref<T>` to the current value. This marks the value as "seen", so the next `changed()` will wait for a new update.
- **`borrow_and_update()`**: Same as `borrow()`, but also marks the value as seen (equivalent to `borrow()` followed by resetting the changed flag).

```rust
// Configuration hot-reload pattern
let (config_tx, config_rx) = watch::channel(AppConfig::default());

// Spawn multiple handlers that react to config changes
for i in 0..4 {
    let mut rx = config_rx.clone();
    tokio::spawn(async move {
        loop {
            // Wait for config to change
            if rx.changed().await.is_err() {
                break; // Sender dropped
            }
            let config = rx.borrow_and_update().clone();
            apply_config(i, config);
        }
    });
}

// Update config from a file watcher
config_tx.send(load_config_from_file()?)?;
```

### Sender Methods

- `tx.send(value)` -- replace the current value and notify all receivers.
- `tx.send_modify(|v| { ... })` -- modify the value in-place and notify.
- `tx.send_if_modified(|v| { ... })` -- modify and notify only if the closure returns `true`.
- `tx.borrow()` -- read the current value from the sender side.
- `tx.subscribe()` -- create a new receiver.

---

## 9.6 Mutex\<T\>

An async-aware mutex that can be held across `.await` points.

```rust
use tokio::sync::Mutex;
use std::sync::Arc;

let data = Arc::new(Mutex::new(0));

let data_clone = data.clone();
tokio::spawn(async move {
    let mut lock = data_clone.lock().await;
    *lock += 1;
    // lock is held across this await point -- safe with tokio::sync::Mutex
    some_async_operation().await;
    *lock += 1;
});
```

### FIFO Fairness

The Tokio mutex uses a FIFO waiter queue. When the lock is released, the *oldest* waiting task is woken. This prevents starvation but means the mutex is not "fast-path optimized" the way `std::sync::Mutex` is.

### When to Use tokio::sync::Mutex vs std::sync::Mutex

| Criterion | `tokio::sync::Mutex` | `std::sync::Mutex` |
|-----------|----------------------|---------------------|
| Held across `.await` | Yes | **No** -- can deadlock |
| Performance (no contention) | Slower (async overhead) | Faster |
| Performance (high contention) | Tasks yield, don't block threads | Threads spin/park |
| Guard is `Send` | Yes | Only if `T: Send` |

**Rule of thumb**: Use `std::sync::Mutex` for short critical sections that don't cross `.await` points. Use `tokio::sync::Mutex` when you must hold the lock across an `.await`.

```rust
// Prefer std::sync::Mutex for short, sync-only critical sections
let data = Arc::new(std::sync::Mutex::new(HashMap::new()));

tokio::spawn(async move {
    // Lock, update, unlock -- no .await while locked
    {
        let mut map = data.lock().unwrap();
        map.insert("key", "value");
    } // Lock released here

    do_async_work().await;
});
```

### try_lock()

Non-blocking lock attempt:

```rust
let mutex = Mutex::new(5);

match mutex.try_lock() {
    Ok(guard) => println!("Locked: {}", *guard),
    Err(_) => println!("Lock is held by another task"),
}
```

### OwnedMutexGuard

The standard `MutexGuard` borrows the `Mutex`. `OwnedMutexGuard` holds an `Arc<Mutex<T>>`, allowing the guard to be moved across tasks:

```rust
let mutex = Arc::new(Mutex::new(0));
let guard = mutex.clone().lock_owned().await;

// guard can be sent to another task
tokio::spawn(async move {
    println!("{}", *guard);
});
```

---

## 9.7 RwLock\<T\>

An async read-write lock that allows multiple concurrent readers or one exclusive writer.

```rust
use tokio::sync::RwLock;

let lock = RwLock::new(vec![1, 2, 3]);

// Multiple readers can access concurrently
let read_guard = lock.read().await;
println!("Length: {}", read_guard.len());
drop(read_guard);

// Writer gets exclusive access
let mut write_guard = lock.write().await;
write_guard.push(4);
```

### Write-Preferring Policy

The Tokio `RwLock` is **write-preferring**: when a writer is waiting, new read requests are blocked even if readers currently hold the lock. This prevents writer starvation at the cost of potentially reduced read throughput.

![Write-Preferring RwLock](diagrams/36-rwlock-write-preferring.svg)

### Key Methods

| Method | Returns | Behavior |
|--------|---------|----------|
| `read().await` | `RwLockReadGuard` | Shared read access |
| `write().await` | `RwLockWriteGuard` | Exclusive write access |
| `try_read()` | `Result<RwLockReadGuard>` | Non-blocking read |
| `try_write()` | `Result<RwLockWriteGuard>` | Non-blocking write |
| `read_owned().await` | `OwnedRwLockReadGuard` | Owned read guard |
| `write_owned().await` | `OwnedRwLockWriteGuard` | Owned write guard |

---

## 9.8 Semaphore

A counting semaphore that controls access to a shared resource with a configurable number of permits.

```rust
use tokio::sync::Semaphore;
use std::sync::Arc;

// Allow up to 3 concurrent database connections
let semaphore = Arc::new(Semaphore::new(3));

for i in 0..10 {
    let sem = semaphore.clone();
    tokio::spawn(async move {
        let _permit = sem.acquire().await.unwrap();
        // At most 3 tasks execute this section concurrently
        perform_database_query(i).await;
        // permit dropped here, releasing the slot
    });
}
```

### Underlying Implementation: BatchSemaphore

All of Tokio's async synchronization primitives are built on top of the `BatchSemaphore` (in `tokio/src/sync/batch_semaphore.rs`). The `Mutex` is a `Semaphore(1)`, and the `RwLock` uses the semaphore for reader/writer tracking.

### Multiple Permits

```rust
let sem = Semaphore::new(10);

// Acquire multiple permits at once
let permit = sem.acquire_many(5).await.unwrap();
println!("Remaining permits: {}", sem.available_permits()); // 5

// Try to acquire without waiting
match sem.try_acquire_many(3) {
    Ok(permit) => println!("Got 3 permits"),
    Err(_) => println!("Not enough permits"),
}
```

### OwnedSemaphorePermit

Like `OwnedMutexGuard`, `OwnedSemaphorePermit` holds an `Arc<Semaphore>`, allowing the permit to be transferred across task boundaries:

```rust
let sem = Arc::new(Semaphore::new(1));
let permit = Semaphore::acquire_owned(sem.clone()).await.unwrap();

tokio::spawn(async move {
    do_work().await;
    drop(permit); // Release from a different task
});
```

### Rate Limiting Pattern

```rust
use tokio::sync::Semaphore;
use tokio::time;

// Simple rate limiter: 10 requests per second
let sem = Arc::new(Semaphore::new(10));

// Replenish permits periodically
let sem_clone = sem.clone();
tokio::spawn(async move {
    let mut interval = time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        let to_add = 10 - sem_clone.available_permits();
        sem_clone.add_permits(to_add);
    }
});

// Each request acquires a permit
let _permit = sem.acquire().await.unwrap();
handle_request().await;
```

---

## 9.9 Notify

A lightweight notification primitive. It carries no data -- it just signals that something happened.

```rust
use tokio::sync::Notify;
use std::sync::Arc;

let notify = Arc::new(Notify::new());

let notify_clone = notify.clone();
tokio::spawn(async move {
    // Do some work...
    prepare_data().await;
    // Signal that data is ready
    notify_clone.notify_one();
});

// Wait for the signal
notify.notified().await;
println!("Data is ready!");
```

### notify_one() vs notify_waiters()

- **`notify_one()`**: Wakes a single waiting task (FIFO order). If no task is currently waiting, the notification is stored and the next call to `notified().await` returns immediately.
- **`notify_waiters()`**: Wakes *all* currently waiting tasks. Does not store the notification -- tasks that call `notified()` after `notify_waiters()` will wait.

```rust
let notify = Arc::new(Notify::new());

// Stored notification -- notify_one before anyone waits
notify.notify_one();
notify.notified().await; // Returns immediately

// Wake all waiters
// (spawn several tasks that call notify.notified().await)
notify.notify_waiters(); // All waiting tasks wake up
```

### Common Pattern: Async Condition Variable

```rust
use tokio::sync::Notify;
use std::sync::{Arc, Mutex};

struct SharedState {
    data: Mutex<Vec<u8>>,
    notify: Notify,
}

impl SharedState {
    async fn wait_for_data(&self) -> Vec<u8> {
        loop {
            // Check condition
            {
                let data = self.data.lock().unwrap();
                if !data.is_empty() {
                    return data.clone();
                }
            }
            // Wait for notification, then recheck
            self.notify.notified().await;
        }
    }

    fn push_data(&self, bytes: &[u8]) {
        self.data.lock().unwrap().extend_from_slice(bytes);
        self.notify.notify_one();
    }
}
```

---

## 9.10 Barrier

A synchronization point where N tasks must arrive before any of them proceed.

```rust
use tokio::sync::Barrier;
use std::sync::Arc;

let barrier = Arc::new(Barrier::new(5));

let mut handles = Vec::new();
for i in 0..5 {
    let b = barrier.clone();
    handles.push(tokio::spawn(async move {
        println!("Task {i} doing setup...");
        // All tasks wait here until all 5 arrive
        let result = b.wait().await;
        println!("Task {i} proceeding");

        // Exactly one task is designated the "leader"
        if result.is_leader() {
            println!("Task {i} is the leader");
        }
    }));
}

for h in handles {
    h.await.unwrap();
}
```

The barrier is reusable -- after all tasks pass through, it resets for the next round.

---

## 9.11 OnceCell

An async equivalent of `std::sync::OnceLock`. Initializes a value exactly once, even under concurrent access.

```rust
use tokio::sync::OnceCell;

static DB_POOL: OnceCell<DbPool> = OnceCell::const_new();

async fn get_db_pool() -> &'static DbPool {
    DB_POOL
        .get_or_init(|| async {
            DbPool::connect("postgres://localhost/mydb")
                .await
                .expect("Failed to connect to database")
        })
        .await
}
```

### Key Methods

- `get_or_init(f).await` -- returns the value, initializing it with `f` if not yet set. All concurrent callers wait for the first initialization.
- `get_or_try_init(f).await` -- same, but `f` returns a `Result`. On failure, the cell remains uninitialized and the next caller retries.
- `get()` -- returns `Some(&T)` if initialized, `None` otherwise.
- `set(value)` -- set the value; returns `Err(value)` if already initialized.

---

## 9.12 Key Source Files

| File | Contents |
|------|----------|
| `tokio/src/sync/mpsc/` | mpsc channel: `chan.rs` (core), `bounded.rs`, `unbounded.rs`, `block.rs` (block allocation) |
| `tokio/src/sync/oneshot.rs` | One-shot channel implementation |
| `tokio/src/sync/broadcast.rs` | Broadcast channel with ring buffer |
| `tokio/src/sync/watch.rs` | Watch channel for latest-value observation |
| `tokio/src/sync/mutex.rs` | Async mutex |
| `tokio/src/sync/rwlock/` | Async read-write lock |
| `tokio/src/sync/semaphore.rs` | Public semaphore API |
| `tokio/src/sync/batch_semaphore.rs` | Core semaphore implementation (used by Mutex, RwLock, mpsc) |
| `tokio/src/sync/notify.rs` | Notification primitive |
| `tokio/src/sync/barrier.rs` | Barrier synchronization |
| `tokio/src/sync/once_cell.rs` | Async lazy initialization |
