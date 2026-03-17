# Chapter 5: Multi-Thread Scheduler & Work Stealing

The multi-thread scheduler is Tokio's default runtime. It distributes async
tasks across a pool of worker threads using a sophisticated work-stealing
algorithm inspired by Go's scheduler and academic research on lock-free data
structures.

![Work Stealing](diagrams/03-work-stealing.svg)

## Architecture Overview

![Multi-Thread Architecture](diagrams/16-multi-thread-arch.svg)

The runtime creates N worker threads (defaulting to the number of CPU cores).
Each worker has:

- A **LIFO slot** -- holds a single recently-scheduled task for cache locality
- A **local run queue** -- 256-slot lock-free ring buffer
- A **Parker** -- for sleeping when no work is available
- **Stats** -- per-worker metrics and tuning parameters
- A **FastRand** -- random number generator for steal target selection

All workers share:

- A **global inject queue** -- for tasks spawned from outside the runtime
- An **`Idle` coordinator** -- tracks which workers are sleeping/searching
- An **`OwnedTasks`** collection -- tracks all live tasks for shutdown

## The Worker Struct

```rust
struct Core {
    tick: u32,                          // Maintenance counter
    lifo_slot: Option<Notified>,        // Last-spawned task (LIFO)
    lifo_enabled: bool,                 // Can be disabled temporarily
    run_queue: queue::Local<Arc<Handle>>, // 256-slot local queue
    is_searching: bool,                 // Currently looking for work?
    is_shutdown: bool,                  // Shutdown signal received?
    park: Option<Parker>,               // Thread parking mechanism
    stats: Stats,                       // Metrics + tuning
    global_queue_interval: u32,         // Ticks between inject checks
    rand: FastRand,                     // For random steal targets
}
```

The `Core` is wrapped in an `AtomicCell` so it can be handed off to a
different thread during `block_in_place()`.

## The Work-Stealing Algorithm

When a worker runs out of tasks, it searches for work in a specific order:

![Work-Stealing Algorithm](diagrams/17-work-stealing-algo.svg)

### Step-by-step in code

The main loop is driven by `Context::run()`:

```rust
fn run(&self, mut core: Box<Core>) -> RunResult {
    while !core.is_shutdown {
        core.tick();
        core = self.maintenance(core);

        // Steps 1-3: check local work + periodic inject check
        if let Some(task) = core.next_task(&self.worker) {
            core = self.run_task(task, core)?;
            continue;
        }

        // Steps 4-5: steal from others, then check inject
        if let Some(task) = core.steal_work(&self.worker) {
            core = self.run_task(task, core)?;
        } else {
            // Step 6: park
            core = self.park(core);
        }
    }
    // ...
}
```

The `next_task` method implements steps 1-3:

```rust
fn next_task(&mut self, worker: &Worker) -> Option<Notified> {
    if self.tick % self.global_queue_interval == 0 {
        // Periodically check the global queue first to prevent starvation
        worker.handle.next_remote_task()
            .or_else(|| self.next_local_task())
    } else {
        self.next_local_task()  // LIFO slot, then local queue
            .or_else(|| /* batch-pull from inject queue */)
    }
}

fn next_local_task(&mut self) -> Option<Notified> {
    self.lifo_slot.take().or_else(|| self.run_queue.pop())
}
```

The `steal_work` method implements steps 4-5:

```rust
fn steal_work(&mut self, worker: &Worker) -> Option<Notified> {
    if !self.transition_to_searching(worker) {
        return None;  // Too many workers already searching
    }

    let num = worker.handle.shared.remotes.len();
    let start = self.rand.fastrand_n(num as u32) as usize;

    for i in 0..num {
        let i = (start + i) % num;
        if i == worker.index { continue; }  // Don't steal from self

        if let Some(task) = worker.handle.shared.remotes[i]
            .steal.steal_into(&mut self.run_queue, &mut self.stats)
        {
            return Some(task);
        }
    }

    // Fallback: try the global inject queue
    worker.handle.next_remote_task()
}
```

## Local Queue Implementation (queue.rs)

The local queue is a lock-free, single-producer multi-consumer ring buffer
with 256 fixed slots. This is one of the most performance-critical data
structures in Tokio.

### Memory Layout

![Local Queue Memory Layout](diagrams/18-local-queue-layout.svg)

The `head` is a packed atomic u64 containing two u32 values:
- **`real`** (LSB): the actual head, advanced by the local consumer
- **`steal`** (MSB): set by a stealer to claim a batch; prevents ABA issues

When `steal == real`, no steal is in progress. The wider integer types provide
ABA resilience (see issue #5041).

### Push Operation (producer only)

![Push Operation](diagrams/19-push-operation.svg)

### Pop Operation (local consumer only)

```rust
fn pop(&mut self) -> Option<Notified> {
    let (steal, real) = unpack(self.inner.head.load(Acquire));
    let tail = self.inner.tail.unsync_load();  // Only we write tail

    if real == tail { return None; }  // Empty

    // Advance real head, keeping steal in place if different
    let next = if steal == real {
        pack(real + 1, real + 1)
    } else {
        pack(steal, real + 1)
    };

    // CAS to claim the slot (may race with stealers)
    self.inner.head.compare_exchange(head, next, AcqRel, Acquire);
    // Read and return the task from buffer[real & 0xFF]
}
```

### Steal Operation (remote consumers)

Stealing takes half the victim's queue in a single atomic operation:

```
steal_into(dst_queue):
│
├─ Load victim's head and tail
│  n = available_tasks - available_tasks / 2   (take half, rounding up)
│
├─ CAS victim's head: advance `real` but keep `steal` in place
│  This "locks" the range being stolen (prevents other stealers)
│
├─ Copy n tasks from victim's buffer to our buffer
│
├─ CAS victim's head: advance `steal` to match `real`
│  This "unlocks" and completes the steal
│
└─ Return one stolen task immediately; the rest go in our local queue
```

The two-phase CAS protocol (first advance `real`, then advance `steal`) is
critical:
1. Between the two CAS operations, no other thread can steal from the victim.
2. The victim's local pop still works because it only advances `real`.
3. If another stealer arrives mid-steal, it sees `steal != real` and backs off.

### Overflow

When the local queue is full (256 tasks), half the queue is moved to the
global inject queue:

```rust
const NUM_TASKS_TAKEN: u32 = (LOCAL_QUEUE_CAPACITY / 2) as u32;  // 128

fn push_overflow(&mut self, task, head, tail, overflow) {
    // CAS to claim 128 entries from the front
    self.inner.head.compare_exchange(
        pack(head, head),
        pack(head + 128, head + 128),
        Release, Relaxed
    );
    // Move claimed entries + the new task to the inject queue
    overflow.push(batch_of_129_tasks);
}
```

## LIFO Slot Optimization

The LIFO slot is a critical optimization for message-passing patterns. When
task A sends a message to task B, waking B:

```
Without LIFO slot:           With LIFO slot:
  A wakes B                    A wakes B
  B goes to back of queue      B goes to LIFO slot
  A continues                  A continues
  ... many tasks later ...     A yields/completes
  B finally runs               B runs IMMEDIATELY
  (cache is cold)              (cache is hot!)
```

The LIFO slot provides **temporal locality**: the last task scheduled is the
first to run. This is especially beneficial for request-response patterns
where task A sends data to task B and B should process it while the data is
still in CPU cache.

To prevent the LIFO slot from starving other tasks:

- LIFO polls are **limited to 3 per tick** (`MAX_LIFO_POLLS_PER_TICK = 3`)
- After 3 consecutive LIFO polls, `lifo_enabled` is set to `false` and
  subsequent tasks go to the back of the run queue
- The flag is reset at the start of each new top-level task execution

```rust
// In run_task(), after running the main task:
loop {
    let task = match core.lifo_slot.take() {
        Some(task) => task,
        None => return Ok(core),  // No LIFO task, done
    };

    if !coop::has_budget_remaining() {
        // Push to back of queue instead
        core.run_queue.push_back_or_overflow(task, ...);
        return Ok(core);
    }

    lifo_polls += 1;
    if lifo_polls >= MAX_LIFO_POLLS_PER_TICK {
        core.lifo_enabled = false;  // Disable until next tick
    }

    task.run();
}
```

## Idle Management (idle.rs)

The idle subsystem coordinates worker sleep/wake to balance power consumption
against latency.

### Packed Atomic State

![Idle Management State](diagrams/20-idle-state.svg)

- **`search_count`**: number of workers actively searching for work (stealing)
- **`unpark_count`**: number of workers that are awake (not parked)

### The "Max 50% Searching" Rule

At most half the workers may be in the SEARCHING state simultaneously:

```rust
fn transition_worker_to_searching(&self) -> bool {
    let state = State(self.state.load(SeqCst));
    // Only transition if fewer than half of unparked workers are searching
    if 2 * state.search_count() >= state.unpark_count() {
        return false;
    }
    // Increment search count
    // ...
    true
}
```

This prevents thundering herd problems -- if all workers tried to steal
simultaneously, they would contend on each other's queues.

### Wake Protocol

When new work arrives and no worker is searching:

![Wake Protocol](diagrams/21-wake-protocol.svg)

### Sleeping Workers

Sleeping workers are tracked in a `Vec<usize>` (the sleepers list), protected
by the scheduler mutex. When a worker parks:

1. It decrements `unpark_count` (and `search_count` if it was searching)
2. It pushes its index onto the sleepers list
3. It calls `park()` on its Parker to actually sleep

When the **last** searching worker transitions to parked, it performs one
final check of all queues. If work is found, it wakes another worker. This
prevents a race where work is submitted just as the last searcher goes to
sleep.

## Global Inject Queue

The inject queue is used for:
1. Tasks spawned from **outside** the runtime (e.g., from a non-Tokio thread)
2. **Overflow** from a full local queue (half the queue is moved here)
3. Periodic fairness checks (every `global_queue_interval` ticks)

It is implemented as a linked list with:
- An `AtomicBool` for the closed flag
- A `Mutex`-protected `Synced` struct containing the actual list

When workers pull from the inject queue, they take a proportional batch:
```rust
let n = inject.len() / num_workers + 1;  // Fair share
let n = min(n, remaining_local_capacity / 2);
let n = max(n, 1);  // At least one
```

## Maintenance Tick

Every tick, the worker increments its counter and periodically runs
maintenance:

```rust
fn maintenance(&self, mut core: Box<Core>) -> Box<Core> {
    // Only run maintenance every so often
    if core.tick % self.worker.handle.shared.config.event_interval != 0 {
        return core;
    }

    core.stats.end_processing_scheduled_tasks();

    // Park briefly to poll I/O and timers without blocking
    core = self.park_yield(core);

    core.stats.start_processing_scheduled_tasks();
    core
}
```

The maintenance tick ensures that:
- **I/O events** are polled regularly (not just when a worker parks)
- **Timer expirations** are checked
- **Metrics** are submitted to the shared worker metrics
- The **global queue interval** is tuned based on workload characteristics
- The **shutdown flag** is checked

## `block_in_place`

The multi-thread scheduler supports `block_in_place()`, which allows a task
to perform synchronous blocking without stalling the runtime:

```rust
tokio::task::block_in_place(|| {
    // Synchronous blocking code here
    std::thread::sleep(std::time::Duration::from_secs(1));
});
```

How it works:

1. The current worker's LIFO slot task is moved to the local run queue
   (so it can be stolen)
2. The `Core` is placed back in the worker's `AtomicCell`
3. A **new thread** is spawned to pick up the `Core` and continue running
   the scheduler
4. The original thread executes the blocking closure
5. When the closure returns, the original thread tries to reclaim the Core

This is why the `Core` lives in an `AtomicCell` -- it enables zero-copy
handoff between threads.

## Performance Characteristics

| Operation | Complexity | Notes |
|---|---|---|
| Local push | O(1) | Single atomic store |
| Local pop | O(1) | CAS on head |
| Steal (half queue) | O(n) | n = tasks stolen, two CAS operations |
| Inject push | O(1) | Mutex-protected |
| Inject pop batch | O(k) | k = batch size |
| Worker wake | O(1) | Atomic + condvar signal |

## Key Source Files

| File | Purpose |
|---|---|
| `tokio/src/runtime/scheduler/multi_thread/worker.rs` | Worker loop, stealing, parking |
| `tokio/src/runtime/scheduler/multi_thread/queue.rs` | Lock-free 256-slot local queue |
| `tokio/src/runtime/scheduler/multi_thread/idle.rs` | Idle worker coordination |
| `tokio/src/runtime/scheduler/inject/shared.rs` | Global inject queue |
| `tokio/src/runtime/scheduler/multi_thread/stats.rs` | Per-worker statistics and tuning |
| `tokio/src/runtime/scheduler/multi_thread/counters.rs` | Internal performance counters |
