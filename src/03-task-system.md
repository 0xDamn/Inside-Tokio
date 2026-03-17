# Chapter 3: Task System

The task system is the core execution unit of the Tokio runtime. Every `tokio::spawn()` call creates a task -- an independently scheduled future that is driven to completion by the scheduler. This chapter covers the internal memory layout, atomic state machine, execution harness, reference counting, and cancellation mechanism.

![Task Lifecycle](diagrams/02-task-lifecycle.svg)

---

## 3.1 Overview

A Tokio task is more than just a future. It is a self-contained allocation that holds:

- The future (or its output, once complete)
- An atomic state machine for synchronization
- A vtable for type-erased operations
- Linked-list pointers for queue membership
- A waker for the `JoinHandle`
- A reference count

The task module lives in `tokio/src/runtime/task/`. The module-level documentation in `mod.rs` is an excellent companion to this chapter.

### Task Reference Types

A task can be referenced by several handle types, each representing a different role:

| Reference Type | Purpose | Ref-count contribution |
|----------------|---------|----------------------|
| `OwnedTask` | Stored in `OwnedTasks` or `LocalOwnedTasks`. Represents the scheduler's ownership of the task. | 1 |
| `Notified` | Indicates the task is in a run queue and ready to be polled. | 1 |
| `JoinHandle` | Allows the caller to `.await` the task's result. | 1 |
| `Waker` | Any number of waker clones can exist. Each holds a ref-count. | 1 each |
| `Unowned` | Used for tasks not bound to any runtime (e.g., blocking tasks). | 2 |

---

## 3.2 Task Memory Layout

Every task is stored in a single heap allocation as a `Cell<T, S>` (defined in `tokio/src/runtime/task/core.rs`):

```rust
#[repr(C)]
pub(super) struct Cell<T: Future, S> {
    /// Hot task state data
    pub(super) header: Header,

    /// Either the future or output, depending on the execution stage.
    pub(super) core: Core<T, S>,

    /// Cold data
    pub(super) trailer: Trailer,
}
```

The `#[repr(C)]` layout is critical: it guarantees that `Header` is at offset 0, which allows the runtime to cast between `*mut Cell<T, S>` and `*mut Header` without knowing the concrete types `T` and `S`. This is the foundation of type-erased task operations.

The struct is also cache-padded with architecture-specific alignment attributes (128 bytes on x86_64 and aarch64, 64 bytes on most others) to avoid false sharing between tasks in different cache lines.

### Header (Hot Path)

```rust
#[repr(C)]
pub(crate) struct Header {
    /// Task state -- an atomic usize encoding lifecycle, flags, and ref-count.
    pub(super) state: State,

    /// Pointer to next task, used with the injection queue.
    pub(super) queue_next: UnsafeCell<Option<NonNull<Header>>>,

    /// Table of function pointers for executing actions on the task.
    pub(super) vtable: &'static Vtable,

    /// ID of the OwnedTasks list this task belongs to.
    pub(super) owner_id: UnsafeCell<Option<NonZeroU64>>,
}
```

The header is accessed on every poll and every state transition, which is why it is placed first in the struct (hot path). Key fields:

- **`state`**: An `AtomicUsize` that encodes the task's lifecycle, notification status, cancellation flag, and reference count in a single word. See Section 3.3.
- **`queue_next`**: An intrusive linked-list pointer used when the task is in the scheduler's inject queue. Only the `Notified` reference has exclusive access to this field.
- **`vtable`**: A static table of function pointers (`poll`, `schedule`, `dealloc`, etc.) that allow type-erased operations on the task. See `tokio/src/runtime/task/raw.rs`.
- **`owner_id`**: Identifies which `OwnedTasks` list this task belongs to. Set once during binding and never changed (immutable after construction).

### Core (Generic)

```rust
#[repr(C)]
pub(super) struct Core<T: Future, S> {
    /// Scheduler used to drive this future.
    pub(super) scheduler: S,

    /// The task's ID, used for populating JoinErrors.
    pub(super) task_id: Id,

    /// Either the future or the output.
    pub(super) stage: CoreStage<T>,
}
```

The `stage` field is a union-like enum that transitions through the task's lifecycle:

```rust
pub(super) enum Stage<T: Future> {
    Running(T),     // The future is still being polled
    Finished(super::Result<T::Output>),  // The future has completed (Ok or panic Err)
    Consumed,       // The output has been taken by the JoinHandle
}
```

### Trailer (Cold Path)

```rust
pub(super) struct Trailer {
    /// Pointers for the linked list in OwnedTasks.
    pub(super) owned: linked_list::Pointers<Header>,

    /// Consumer task waiting on completion (JoinHandle's waker).
    pub(super) waker: UnsafeCell<Option<Waker>>,

    /// Optional hooks needed in the harness.
    pub(super) hooks: TaskHarnessScheduleHooks,
}
```

The trailer stores data that is only accessed during task creation, completion, or shutdown:

- **`owned`**: Intrusive doubly-linked list pointers for the `OwnedTasks` collection. Only the `OwnedTask` reference accesses these.
- **`waker`**: The waker stored by the `JoinHandle` when it is polled. When the task completes, this waker is invoked to wake the joining task. Access is controlled by the `JOIN_WAKER` bit in the state.
- **`hooks`**: Task-level schedule hooks (e.g., `before_spawn`, `after_termination`).

### Visual Layout

![Task Memory Layout](diagrams/08-task-memory-layout.svg)

---

## 3.3 State Machine

The task's state is encoded in a single `AtomicUsize` (`tokio/src/runtime/task/state.rs`). This enables lock-free state transitions using compare-and-swap operations.

### Bit Layout

![Task State Bits](diagrams/09-task-state-bits.svg)

### Bit Definitions

| Bit | Name | Value | Description |
|-----|------|-------|-------------|
| 0 | `RUNNING` | `0b00_0001` | The task is currently being polled or cancelled. Acts as a lock around the `stage` field. |
| 1 | `COMPLETE` | `0b00_0010` | The future has completed. Once set, never unset. Mutually exclusive with `RUNNING`. |
| 2 | `NOTIFIED` | `0b00_0100` | A `Notified` handle exists -- the task is in a run queue. |
| 3 | `JOIN_INTEREST` | `0b00_1000` | A `JoinHandle` exists. |
| 4 | `JOIN_WAKER` | `0b01_0000` | Access control bit for the waker field. Used to coordinate between the completing thread and the joining thread. |
| 5 | `CANCELLED` | `0b10_0000` | The task should be cancelled at the next opportunity. |
| 6+ | `REF_COUNT` | Upper bits | The reference count, shifted left by `REF_COUNT_SHIFT` (6). |

### Initial State

A task is initialized with:

```rust
const INITIAL_STATE: usize = (REF_ONE * 3) | JOIN_INTEREST | NOTIFIED;
```

This means:
- **3 references**: `OwnedTasks` (1) + `Notified` (1) + `JoinHandle` (1)
- **`JOIN_INTEREST`** is set because a `JoinHandle` exists
- **`NOTIFIED`** is set because the task starts in a run queue

---

## 3.4 State Transitions

### Lifecycle

![Task State Transitions](diagrams/10-task-state-transitions.svg)

### Key Transitions

| Transition | From | To | What happens |
|-----------|------|----|-------------|
| `transition_to_running()` | NOTIFIED | RUNNING | Scheduler picks the task up. Clears NOTIFIED, sets RUNNING. If CANCELLED is set, returns `Cancelled`. |
| `transition_to_idle()` | RUNNING | IDLE | Future returned `Poll::Pending`. Clears RUNNING. If NOTIFIED was set during poll, returns `OkNotified`. |
| `transition_to_complete()` | RUNNING | COMPLETE | Future returned `Poll::Ready`. Clears RUNNING, sets COMPLETE. |
| `transition_to_notified_by_val()` | IDLE | NOTIFIED | Waker is consumed (`wake()`). Sets NOTIFIED, increments ref-count for new `Notified` handle. |
| `transition_to_notified_by_ref()` | IDLE | NOTIFIED | Waker is cloned (`wake_by_ref()`). Sets NOTIFIED, increments ref-count for new `Notified` handle. |
| `transition_to_notified_and_cancel()` | any | NOTIFIED+CANCELLED | `abort()` called. Sets CANCELLED and NOTIFIED so the scheduler will pick up the task and drop the future. |

---

## 3.5 The Harness

The `Harness<T, S>` (in `tokio/src/runtime/task/harness.rs`) is the typed execution engine that drives task polling. It is the bridge between the type-erased `RawTask` and the concrete `Future` + `Schedule` types.

```rust
pub(super) struct Harness<T: Future, S: 'static> {
    cell: NonNull<Cell<T, S>>,
}
```

### `Harness::poll()`

This is the main entry point, called by the scheduler when it wants to drive a task forward:

![Harness Poll Flow](diagrams/11-harness-poll-flow.svg)

### Poll Mechanics

1. **`transition_to_running()`**: The harness attempts to acquire the RUNNING bit via CAS. If the task is CANCELLED, it takes the cancellation path instead.

2. **Poll the future**: A `Waker` is created from the task's raw pointer (via `waker_ref`). The future is pinned and polled with this waker. If the future panics, the panic is caught and stored as an `Err` in the stage.

3. **Handle the result**:
   - If `Poll::Pending`, the harness calls `transition_to_idle()`. If the task was re-notified during the poll (another thread called `wake()`), the transition returns `OkNotified`, and the task is immediately rescheduled.
   - If `Poll::Ready`, the output is stored in the stage, and `transition_to_complete()` is called.

4. **Completion**: The `complete()` method reads the join waker from the trailer and wakes it, notifying the `JoinHandle` that the result is ready.

---

## 3.6 Reference Counting

The reference count occupies the upper bits of the state `AtomicUsize`. It is manipulated atomically alongside the lifecycle flags.

### Initial References

A newly spawned task starts with **3 references**:

1. **`OwnedTasks` reference** -- the scheduler's ownership list holds this. Dropped when the task is removed from the list.
2. **`Notified` reference** -- created when the task is placed in a run queue. Consumed when the scheduler picks the task up for polling.
3. **`JoinHandle` reference** -- held by the caller of `tokio::spawn()`. Dropped when the `JoinHandle` is dropped.

### Incrementing and Decrementing

- **Increment**: When a `Waker` is cloned, the ref-count is incremented. When a new `Notified` is created (via `wake()`), the ref-count is incremented.
- **Decrement**: When any reference is dropped, `ref_dec()` is called. If the count reaches zero, the task memory is deallocated.

### Deallocation

The task is deallocated when the last reference is dropped. The `dealloc()` method:

1. Drops the scheduler reference stored in `Core`.
2. Frees the `Box<Cell<T, S>>` allocation.

This can happen on any thread, which is safe because by the time the ref-count hits zero, no thread has access to the task's fields.

---

## 3.7 JoinHandle

`JoinHandle<T>` (in `tokio/src/runtime/task/join.rs`) is the caller-facing handle returned by `tokio::spawn()`:

```rust
let handle: JoinHandle<i32> = tokio::spawn(async { 42 });
let result: Result<i32, JoinError> = handle.await;
```

### How `.await` works on a JoinHandle

1. The `JoinHandle` is polled by the executor.
2. If the task is not yet complete, the `JoinHandle` stores its own waker in the task's `trailer.waker` field (protected by the `JOIN_WAKER` bit).
3. When the task completes, `Harness::complete()` reads the waker from the trailer and invokes it, waking the task that owns the `JoinHandle`.
4. On the next poll, the `JoinHandle` reads the output from `stage` (which is now `Stage::Finished`), transitions the stage to `Consumed`, and returns the result.

### JoinError

If the spawned task panics, the `JoinHandle` resolves to `Err(JoinError)`. The `JoinError` contains the panic payload and can be inspected or propagated:

```rust
match handle.await {
    Ok(val) => println!("Task returned: {val}"),
    Err(e) if e.is_panic() => {
        // Re-raise the panic
        std::panic::resume_unwind(e.into_panic());
    }
    Err(e) => {
        // Task was cancelled
        println!("Task cancelled: {e}");
    }
}
```

---

## 3.8 Task Cancellation

Tasks can be cancelled in two ways:

### 1. `JoinHandle::abort()`

Calling `abort()` on a `JoinHandle` sets the `CANCELLED` bit and schedules the task for execution. The next time the harness picks up the task, `transition_to_running()` detects the `CANCELLED` flag and drops the future without polling it.

```rust
let handle = tokio::spawn(async {
    // This may never run if aborted quickly enough
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
});

handle.abort();

// The JoinHandle resolves to Err(JoinError) with is_cancelled() == true
match handle.await {
    Err(e) if e.is_cancelled() => println!("Task was cancelled"),
    _ => unreachable!(),
}
```

### 2. Runtime shutdown

When the runtime is dropped, all tasks in the `OwnedTasks` list are cancelled. The scheduler iterates through the list, sets the `CANCELLED` bit on each task, and drops the futures.

### Cancellation Safety

Cancellation happens at `.await` points. If a future is dropped between polls, any state it holds is dropped. This is why "cancellation safety" is an important concept in Tokio -- certain operations (like reading from a channel) may lose data if the future is cancelled at the wrong point.

---

## 3.9 The Vtable and Type Erasure

The scheduler operates on type-erased `RawTask` handles (a `NonNull<Header>` pointer). To perform typed operations (poll, drop, dealloc), each task's header contains a pointer to a static `Vtable`:

```rust
pub(super) struct Vtable {
    pub(super) poll: unsafe fn(NonNull<Header>),
    pub(super) schedule: unsafe fn(NonNull<Header>),
    pub(super) dealloc: unsafe fn(NonNull<Header>),
    pub(super) try_read_output: unsafe fn(NonNull<Header>, *mut (), &Waker),
    pub(super) drop_join_handle_slow: unsafe fn(NonNull<Header>),
    pub(super) drop_abort_handle: unsafe fn(NonNull<Header>),
    pub(super) shutdown: unsafe fn(NonNull<Header>),
    pub(super) trailer_offset: usize,
    pub(super) scheduler_offset: usize,
    pub(super) id_offset: usize,
}
```

Each concrete `(T, S)` pair (Future type + Scheduler type) has its own static vtable, generated by `raw::vtable::<T, S>()`. The vtable functions cast the `NonNull<Header>` back to `NonNull<Cell<T, S>>` and delegate to the `Harness`.

This design is similar to how Rust's trait objects work internally, but hand-rolled for maximum control over memory layout and performance.

---

## 3.10 JoinSet

`JoinSet<T>` (in `tokio/src/task/join_set.rs`) is a higher-level collection for managing multiple spawned tasks:

```rust
use tokio::task::JoinSet;

let mut set = JoinSet::new();

for i in 0..10 {
    set.spawn(async move { i * 2 });
}

while let Some(result) = set.join_next().await {
    println!("Got: {:?}", result);
}
```

A `JoinSet` internally stores `AbortHandle`s for all spawned tasks and provides:

- `spawn()` / `spawn_on()` -- spawn a task and track it
- `join_next()` -- await the next task to complete
- `abort_all()` -- cancel all tasks in the set
- `shutdown()` -- cancel all tasks and wait for them to finish
- Automatic cancellation of remaining tasks when the `JoinSet` is dropped

---

## 3.11 Key Source Files

| File | Purpose |
|------|---------|
| `tokio/src/runtime/task/mod.rs` | Module documentation, task reference types, `Schedule` trait. |
| `tokio/src/runtime/task/core.rs` | `Cell<T, S>`, `Header`, `Core`, `Trailer`, `Stage` definitions. |
| `tokio/src/runtime/task/state.rs` | `State` (AtomicUsize), bit constants, all `transition_*` methods. |
| `tokio/src/runtime/task/harness.rs` | `Harness<T, S>`, `poll()`, `complete()`, `shutdown()`. |
| `tokio/src/runtime/task/raw.rs` | `RawTask`, `Vtable`, type-erased task operations. |
| `tokio/src/runtime/task/join.rs` | `JoinHandle<T>` implementation. |
| `tokio/src/runtime/task/waker.rs` | Waker construction from raw task pointers. |
| `tokio/src/runtime/task/abort.rs` | `AbortHandle` implementation. |
| `tokio/src/runtime/task/list.rs` | `OwnedTasks` and `LocalOwnedTasks` collections. |
| `tokio/src/task/join_set.rs` | `JoinSet<T>` implementation. |

---

Next: Chapter 4 -- Current-Thread Scheduler (coming soon)
