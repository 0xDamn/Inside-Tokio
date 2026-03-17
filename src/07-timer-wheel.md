# Chapter 7: Timer Wheel

The timer wheel is Tokio's mechanism for efficiently managing thousands of
concurrent timers -- `sleep()`, `timeout()`, and `interval()`. Rather than
using a heap (O(log n) insertion), Tokio uses a hierarchical timer wheel that
achieves O(1) insertion and cancellation with amortized O(1) expiration.

![Timer Wheel](diagrams/05-timer-wheel.svg)

## Purpose

Async applications create timers constantly:

```rust
// Every HTTP request might have a timeout
tokio::time::timeout(Duration::from_secs(30), handle_request()).await;

// Connection keepalive timers
tokio::time::sleep(Duration::from_secs(60)).await;

// Periodic health checks
let mut interval = tokio::time::interval(Duration::from_secs(5));
loop {
    interval.tick().await;
    check_health().await;
}
```

A server handling 100,000 concurrent connections might have 100,000+ active
timers simultaneously. The timer wheel makes this efficient.

## Hierarchical Timer Wheel Design

The wheel has **6 levels**, each with **64 slots**. Each level covers a
different time range, with higher levels representing coarser granularity:

```
Level 0:  64 slots x    1ms  =        64ms   (fine-grained)
Level 1:  64 slots x   64ms  =     4,096ms   (~4 seconds)
Level 2:  64 slots x 4,096ms =   262,144ms   (~4.4 minutes)
Level 3:  64 slots x  ~4min  = 16,777,216ms  (~4.7 hours)
Level 4:  64 slots x  ~4hr   =     ~12 days
Level 5:  64 slots x  ~12d   =      ~2 years
```

![Hierarchical Timer Wheel](diagrams/29-timer-wheel-hierarchy.svg)

### Slot Addressing

Each timer's slot is computed from its deadline:

```
slot_index = (deadline >> level_shift) & 0x3F

where level_shift = level * 6
      0x3F = 63 (mask for 64 slots)
```

For example, a timer with deadline = 150ms:

```
Level 0: slot = (150 >> 0) & 0x3F = 150 & 63 = 22
  But 150 > 64ms (Level 0 range), so check Level 1:

Level 1: slot = (150 >> 6) & 0x3F = 2 & 63 = 2
  150ms falls within Level 1's range (64ms - 4096ms) ✓
```

The level is chosen based on the distance between the deadline and the
current elapsed time:

```rust
fn level_for(elapsed: u64, when: u64) -> usize {
    const SLOT_MASK: u64 = (1 << 6) - 1;

    let mut masked = elapsed ^ when | SLOT_MASK;
    if masked >= MAX_DURATION {
        masked = MAX_DURATION - 1;
    }

    let leading_zeros = masked.leading_zeros() as usize;
    let significant = 63 - leading_zeros;

    significant / 6  // NUM_LEVELS = 6, each level uses 6 bits
}
```

This uses the XOR of elapsed and deadline to find the most significant
differing bit, then divides by 6 (bits per level) to get the level index.

## Data Structures

### The Wheel

```rust
pub(crate) struct Wheel {
    /// Milliseconds elapsed since the wheel started
    elapsed: u64,

    /// 6 levels, each with 64 slots
    levels: Box<[Level; 6]>,

    /// Entries that have fired and are pending notification
    pending: EntryList,
}
```

### A Level

```rust
pub(crate) struct Level {
    level: usize,

    /// Bit field tracking which slots contain entries.
    /// Bit N is set if slot N has at least one timer.
    occupied: u64,

    /// 64 slots, each a linked list of timer entries
    slot: [EntryList; 64],
}
```

The `occupied` bit field is a critical optimization: instead of scanning all
64 slots to find the next expiration, the wheel uses `trailing_zeros()` on
the bit field to find the first occupied slot in O(1).

### Timer Entries

Each timer entry is an intrusive linked list node:

```
┌─────────── TimerShared ───────────┐
│                                    │
│  state: AtomicU64                  │
│    ├─ registered_when (deadline)   │
│    └─ state flags                  │
│                                    │
│  waker: UnsafeCell<Option<Waker>>  │
│                                    │
│  pointers: Pointers<TimerShared>   │
│    ├─ next: *mut TimerShared       │
│    └─ prev: *mut TimerShared       │
│                                    │
│  driver: UnsafeCell<TimerHandle>   │
│    └─ references the driver        │
└────────────────────────────────────┘
```

Entries are intrusive -- the linked list pointers live inside the entry
itself, avoiding separate heap allocations for list nodes.

## Operations

### Insert

When `tokio::time::sleep(duration)` is called:

![Timer Insert Flow](diagrams/30-timer-insert.svg)

```rust
pub(crate) unsafe fn insert(&mut self, item: TimerHandle)
    -> Result<u64, (TimerHandle, InsertError)>
{
    let when = unsafe { item.sync_when() };

    if when <= self.elapsed {
        return Err((item, InsertError::Elapsed));  // Already expired!
    }

    let level = self.level_for(when);

    unsafe {
        self.levels[level].add_entry(item);
    }

    Ok(when)
}
```

### Advance (Poll)

The driver advances the wheel to the current time on each tick:

![Timer Poll Flow](diagrams/31-timer-poll-flow.svg)

### Cascade

Cascading is what makes the hierarchical design work. When Level 0 completes
a full rotation (64ms), entries from the next Level 1 slot are moved down:

![Cascade Example](diagrams/32-cascade-example.svg)

The cascade happens naturally during `process_expiration`: when a non-Level-0
entry is processed, it is re-inserted into the wheel, which places it at a
lower level (since it is now closer to the current time).

```rust
pub(crate) fn process_expiration(&mut self, expiration: &Expiration) {
    let mut entries = self.take_entries(expiration);

    while let Some(item) = entries.pop_back() {
        match unsafe { item.mark_pending(expiration.deadline) } {
            Ok(()) => {
                // Timer expired -- add to pending list for notification
                self.pending.push_front(item);
            }
            Err(expiration_tick) => {
                // Not yet expired -- cascade to a lower level
                let level = level_for(expiration.deadline, expiration_tick);
                unsafe {
                    self.levels[level].add_entry(item);
                }
            }
        }
    }
}
```

### Cancel

Cancellation removes an entry from its current slot's linked list:

```rust
pub(crate) unsafe fn remove(&mut self, item: NonNull<TimerShared>) {
    unsafe {
        let when = item.as_ref().registered_when();
        if when == STATE_DEREGISTERED {
            // Timer is in the pending list
            self.pending.remove(item);
        } else {
            // Timer is in a wheel slot
            let level = self.level_for(when);
            self.levels[level].remove_entry(item);
        }
    }
}
```

Because entries are intrusive linked list nodes, removal is O(1) -- we just
unlink the node from its neighbors.

### Finding Next Expiration

```rust
fn next_expiration(&self) -> Option<Expiration> {
    if !self.pending.is_empty() {
        // Entries waiting to fire -- expire immediately
        return Some(Expiration {
            level: 0, slot: 0,
            deadline: self.elapsed,
        });
    }

    // Check levels from finest to coarsest
    for (level_num, level) in self.levels.iter().enumerate() {
        if let Some(expiration) = level.next_expiration(self.elapsed) {
            return Some(expiration);
        }
    }

    None  // No timers registered
}
```

Each level finds its next occupied slot using the `occupied` bit field:

```rust
fn next_occupied_slot(&self, now: u64) -> Option<usize> {
    // Current slot position for this level
    let now_slot = (now >> (self.level * 6)) & 0x3F;

    // Rotate the occupied bits so current position is at bit 0
    let occupied = self.occupied.rotate_right(now_slot as u32);

    // Find the first set bit
    if occupied == 0 { return None; }

    let zeros = occupied.trailing_zeros() as usize;
    Some((now_slot as usize + zeros) % 64)
}
```

## Time Source Abstraction

Tokio decouples the timer wheel from the system clock through a time source
abstraction. This enables the `test-util` feature's time manipulation:

```rust
// In tests, you can pause and advance time manually
#[tokio::test]
async fn test_timeout() {
    tokio::time::pause();

    let start = tokio::time::Instant::now();

    // This completes "instantly" because time is paused
    tokio::time::advance(Duration::from_secs(60)).await;

    let sleep = tokio::time::sleep(Duration::from_secs(30));
    tokio::pin!(sleep);

    // The sleep already expired because we advanced past it
    assert!(futures::poll!(sleep).is_ready());

    assert_eq!(start.elapsed(), Duration::from_secs(60));
}
```

When time is paused:
- `Instant::now()` returns the virtual time instead of the real clock
- `advance(duration)` moves the virtual clock forward and fires any timers
  that expire during that interval
- `sleep()` and `timeout()` use the virtual clock for their deadlines

This is invaluable for testing time-dependent logic without actual delays.

## Integration with Public APIs

### `tokio::time::sleep()`

```rust
pub async fn sleep(duration: Duration) {
    sleep_until(Instant::now() + duration).await
}

pub async fn sleep_until(deadline: Instant) -> () {
    // Creates a Sleep future backed by a TimerEntry
    // The TimerEntry is registered with the timer wheel
    // When polled, it checks if the deadline has passed
    // If not, it stores its waker and returns Pending
    // The wheel will wake it when the deadline expires
}
```

### `tokio::time::timeout()`

```rust
pub async fn timeout<F: Future>(duration: Duration, future: F)
    -> Result<F::Output, Elapsed>
{
    // Internally creates a Sleep + select
    // Whichever completes first wins:
    //   - future completes → Ok(output)
    //   - sleep expires → Err(Elapsed)
}
```

### `tokio::time::interval()`

```rust
pub fn interval(period: Duration) -> Interval {
    // Creates a repeating timer
    // Each .tick().await resets the internal Sleep to fire again
    // Handles missed ticks according to MissedTickBehavior:
    //   - Burst: fire immediately for each missed tick
    //   - Delay: reset the interval from now
    //   - Skip: skip missed ticks, keep original cadence
}
```

## Worked Example

Let's trace a `sleep(150ms)` from creation to wakeup:

![Worked Example: sleep(150ms)](diagrams/33-sleep-150ms-example.svg)

## Performance

| Operation | Time Complexity | Notes |
|---|---|---|
| Insert | O(1) | Compute level + slot, append to linked list |
| Cancel | O(1) | Unlink from intrusive linked list |
| Fire (amortized) | O(1) | Pop from pending list |
| Cascade | O(k) | k = entries in the cascading slot |
| Next expiration | O(levels) | 6 levels, uses `trailing_zeros` bit trick |

The hierarchical design means that most timers (short-duration ones) stay in
Level 0 and never need cascading. Long-duration timers cascade at most once
per level they pass through.

Memory usage is also efficient:
- 6 levels x 64 slots = 384 slot headers (linked list heads)
- No per-timer heap allocation (intrusive linked lists)
- The `occupied` bit field (one `u64` per level) enables fast scanning

## Maximum Timer Duration

The wheel can represent timers up to:

```
MAX_DURATION = 2^(6 * 6) - 1 = 2^36 - 1 = 68,719,476,735 ms ≈ 2.18 years
```

Timers beyond this duration are clamped to the top level's slots and may
require multiple rotations to fire correctly.

## Key Source Files

| File | Purpose |
|---|---|
| `tokio/src/runtime/time/mod.rs` | Timer driver, integrates wheel with runtime |
| `tokio/src/runtime/time/wheel/mod.rs` | Wheel implementation: insert, poll, cascade |
| `tokio/src/runtime/time/wheel/level.rs` | Individual level: 64 slots + occupied bitmap |
| `tokio/src/runtime/time/entry.rs` | TimerEntry / TimerShared: per-timer state |
| `tokio/src/time/sleep.rs` | `Sleep` future (public API) |
| `tokio/src/time/interval.rs` | `Interval` stream (public API) |
| `tokio/src/time/timeout.rs` | `Timeout` combinator (public API) |
| `tokio/src/time/instant.rs` | `Instant` with test-time support |
