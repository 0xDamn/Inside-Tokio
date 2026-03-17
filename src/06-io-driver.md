# Chapter 6: I/O Driver (Reactor)

The I/O driver (also called the reactor) is the bridge between the operating
system's I/O readiness notifications and Tokio's async task system. When a TCP
socket becomes readable or a UDP packet arrives, the I/O driver translates that
OS event into a waker invocation that resumes the waiting task.

![I/O Driver](diagrams/04-io-driver.svg)

## Role in the Runtime

![Role in Runtime](diagrams/22-io-role-in-runtime.svg)

The I/O driver's job is simple in concept:
1. Register file descriptors (sockets, pipes, etc.) with the OS
2. Poll the OS for readiness events
3. Dispatch those events to the correct waiting tasks

## Mio Integration

Tokio does not talk to `epoll`/`kqueue`/`IOCP` directly. Instead, it wraps
[mio](https://github.com/tokio-rs/mio), a cross-platform I/O event library:

![Mio Integration](diagrams/23-mio-integration.svg)

Mio provides a unified `Poll` interface that abstracts away platform
differences. Tokio wraps `mio::Poll` and adds:
- Task wakeup integration (connecting readiness to wakers)
- Per-resource state tracking (`ScheduledIo`)
- Registration lifecycle management
- Cross-thread wakeup via `mio::Waker`

## The Driver Struct

```rust
pub(crate) struct Driver {
    /// True when an event with the signal token is received
    signal_ready: bool,

    /// Reuse the mio::Events buffer across calls to poll
    events: mio::Events,

    /// The system event queue
    poll: mio::Poll,
}
```

The `Driver` is deliberately lightweight. It holds:
- The `mio::Poll` instance (the OS event queue handle)
- A reusable `mio::Events` buffer (avoids allocation on every poll)
- A signal readiness flag for Unix signal handling

## The Handle

The `Handle` is the shared, thread-safe reference to the I/O driver:

```rust
pub(crate) struct Handle {
    /// Registers I/O resources with the OS
    registry: mio::Registry,

    /// Tracks all active registrations
    registrations: RegistrationSet,

    /// Synchronized registration state
    synced: Mutex<registration_set::Synced>,

    /// Wakes the driver from another thread
    waker: mio::Waker,

    /// Driver metrics
    pub(crate) metrics: IoDriverMetrics,
}
```

The `mio::Registry` is a cloned handle to the `mio::Poll`'s registry, allowing
any thread to register new I/O resources without needing the `Driver` itself.

## Event Loop: The `turn` Method

The heart of the I/O driver is the `turn` method, called each time the
scheduler parks:

![I/O Driver Turn](diagrams/24-io-driver-turn.svg)

In code:

```rust
fn turn(&mut self, handle: &Handle, max_wait: Option<Duration>) {
    handle.release_pending_registrations();

    match self.poll.poll(&mut self.events, max_wait) {
        Ok(()) => {}
        Err(ref e) if e.kind() == io::ErrorKind::Interrupted => {}
        Err(e) => panic!("unexpected error when polling: {e:?}"),
    }

    for event in self.events.iter() {
        let token = event.token();

        if token == TOKEN_WAKEUP {
            // Just an unblock signal, nothing to do
        } else if token == TOKEN_SIGNAL {
            self.signal_ready = true;
        } else {
            let ready = Ready::from_mio(event);
            // Token encodes a pointer to the ScheduledIo
            let io: &ScheduledIo = unsafe { &*ptr_from_token(token) };

            io.set_readiness(Tick::Set, |curr| curr | ready);
            io.wake(ready);
        }
    }
}
```

## ScheduledIo: Per-Resource State

Every registered I/O resource (socket, pipe, etc.) has an associated
`ScheduledIo` that tracks its readiness state and waiting tasks:

![ScheduledIo Structure](diagrams/25-scheduled-io.svg)

### Readiness Tracking

The `readiness` field is an `AtomicUsize` that packs:
- A **tick** counter in the upper bits (for generation/ABA prevention)
- **Ready flags** in the lower bits (READABLE, WRITABLE, READ_CLOSED,
  WRITE_CLOSED, ERROR)

When the driver receives an event, it atomically ORs the new ready flags
into the readiness word:

```rust
io.set_readiness(Tick::Set, |curr| curr | ready);
```

When a task reads the readiness and finds the operation would block, it
atomically clears the relevant flag:

```rust
io.set_readiness(Tick::Clear(tick), |curr| curr & !interest);
```

The tick value prevents the ABA problem: if the driver sets readiness between
a task's failed I/O attempt and its clear operation, the clear is rejected
because the tick has changed.

### Waker Management

The `Waiters` struct holds wakers for tasks waiting on this resource:

- **`reader`**: a single waker for the task doing `AsyncRead`
- **`writer`**: a single waker for the task doing `AsyncWrite`
- **`list`**: a linked list of waiters using `poll_ready()` / `AsyncFd`

When the driver calls `io.wake(ready)`:

```rust
fn wake(&self, ready: Ready) {
    let mut waiters = self.waiters.lock();

    if ready.is_readable() {
        if let Some(waker) = waiters.reader.take() {
            wake_list.push(waker);
        }
    }

    if ready.is_writable() {
        if let Some(waker) = waiters.writer.take() {
            wake_list.push(waker);
        }
    }

    // Also wake any waiters in the list whose interest matches
    for waiter in waiters.list.iter() {
        if ready.intersects(waiter.interest) {
            if let Some(waker) = waiter.waker.take() {
                wake_list.push(waker);
            }
        }
    }

    drop(waiters);  // Release lock before waking

    // Wake all collected wakers outside the lock
    wake_list.wake_all();
}
```

The lock is released before waking tasks, as waking can trigger scheduling
which should not hold the per-resource lock.

## Registration: Connecting Resources to the Driver

Registration is the process of telling the OS to watch a file descriptor.

### Registration Flow

![Registration Flow](diagrams/26-registration-flow.svg)

The token encoding is the key insight: when the OS reports that file
descriptor X is ready, mio returns the token we provided at registration
time. That token is a pointer to the `ScheduledIo`, so the driver can
directly access the right per-resource state in O(1).

### The Registration Struct

```rust
pub(crate) struct Registration {
    /// Handle to the I/O driver
    handle: scheduler::Handle,

    /// Reference to our ScheduledIo in the reactor
    shared: Arc<ScheduledIo>,
}
```

`Registration` is the runtime-internal type that ties a resource to the
driver. It provides:

- `poll_ready(interest)` -- poll for readiness on specific operations
- `try_io(interest, || ...)` -- attempt I/O if ready, clearing readiness on
  `WouldBlock`

## PollEvented: The User-Facing Wrapper

`PollEvented<E>` wraps a mio event source and its `Registration`, providing
the async interface that higher-level types like `TcpStream` build on:

```rust
pub(crate) struct PollEvented<E: Source> {
    io: Option<E>,
    registration: Registration,
}
```

The typical usage pattern for implementing an async read:

```rust
impl AsyncRead for TcpStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
        -> Poll<io::Result<()>>
    {
        loop {
            // Wait for read readiness
            let ev = ready!(self.registration.poll_read_ready(cx))?;

            // Try the actual I/O operation
            match self.io.read(buf) {
                Ok(n) => return Poll::Ready(Ok(())),
                Err(ref e) if e.kind() == WouldBlock => {
                    // Not actually ready -- clear readiness and retry
                    self.registration.clear_readiness(ev);
                    // Loop back to poll_read_ready
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }
}
```

This implements the **readiness-based** I/O model:
1. Wait until the OS says the socket is readable
2. Try the non-blocking read
3. If it returns `WouldBlock` (spurious wakeup), clear readiness and wait again

## AsyncFd: Arbitrary File Descriptors

`AsyncFd<T>` allows any type wrapping a file descriptor to participate in the
Tokio reactor, even if it is not a mio event source:

```rust
use tokio::io::unix::AsyncFd;

// Wrap a raw file descriptor for use with Tokio
let async_fd = AsyncFd::new(my_fd)?;

// Wait for readability
let mut guard = async_fd.readable().await?;

// Try the I/O operation
match guard.try_io(|inner| {
    // Perform non-blocking read on the inner fd
    my_read(inner.get_ref())
}) {
    Ok(result) => println!("Read: {:?}", result),
    Err(_would_block) => println!("Not ready yet"),
}
```

`AsyncFd` is commonly used for:
- Linux-specific APIs (timerfd, signalfd, eventfd)
- Custom device drivers
- Serial ports
- Any POSIX file descriptor that supports `poll(2)`

## Interest and Ready Flags

### Interest (what we want to know about)

```rust
pub struct Interest(mio::Interest);

impl Interest {
    pub const READABLE: Interest = /* ... */;
    pub const WRITABLE: Interest = /* ... */;

    // Platform-specific:
    pub const ERROR: Interest = /* ... */;  // Linux only
    pub const AIO: Interest = /* ... */;    // FreeBSD only
    pub const LIO: Interest = /* ... */;    // FreeBSD only
}
```

Interest flags are provided at registration time to tell the OS which events
to watch for.

### Ready (what actually happened)

```rust
pub struct Ready(usize);

impl Ready {
    pub const EMPTY:        Ready = Ready(0);
    pub const READABLE:     Ready = Ready(0b0_01);
    pub const WRITABLE:     Ready = Ready(0b0_10);
    pub const READ_CLOSED:  Ready = Ready(0b0_0100);
    pub const WRITE_CLOSED: Ready = Ready(0b0_1000);
    pub const PRIORITY:     Ready = Ready(0b1_0000);
    pub const ERROR:        Ready = Ready(0b10_0000);
}
```

Ready flags are returned by the driver when an event occurs. They tell the
task which operations can be attempted without blocking.

## Cross-Thread Wakeup

When a task needs I/O from a different thread (e.g., spawning a connection
handler that registers a new socket), the driver must be woken to process the
new registration:

```rust
// Handle::unpark -- called from any thread
pub(crate) fn unpark(&self) {
    self.waker.wake().expect("failed to wake I/O driver");
}
```

The `mio::Waker` writes to a special eventfd (Linux) or pipe (macOS) that
is registered with the poll instance using `TOKEN_WAKEUP`. When the driver
sees this token, it simply ignores it -- the purpose was just to unblock
the `poll()` call so the driver can process new registrations.

## Platform Differences

| Platform | Mechanism | Model | Notes |
|---|---|---|---|
| Linux | `epoll` | Readiness-based | Level-triggered by default |
| macOS / BSD | `kqueue` | Readiness-based | Unified events + filters |
| Windows | IOCP | Completion-based | Mio adapts to readiness model |
| WASI | `poll_oneoff` | Readiness-based | Limited threading support |

![Platform Differences](diagrams/27-platform-differences.svg)

- **epoll (Linux)**: Level-triggered; as long as a socket is readable, epoll keeps reporting it. Tokio uses edge-triggered behavior by tracking readiness in `ScheduledIo`.
- **kqueue (macOS / BSD)**: Combines registration and polling in a single syscall. Also supports timers, signals, and process events natively.
- **IOCP (Windows)**: Completion-based — you submit an I/O operation and get notified when it completes (not when it's ready to start). Mio adapts this to a readiness-based model for Tokio.

## io_uring Support (Unstable)

Tokio has experimental support for `io_uring`, Linux's modern completion-based
I/O interface:

```rust
// Requires: tokio_unstable cfg flag + "io-uring" feature
// Currently Linux-only, x86_64/aarch64
```

io_uring fundamentally changes the I/O model:
- **Readiness-based** (epoll): "the socket is ready" -> application calls
  `read()` -> kernel copies data
- **Completion-based** (io_uring): application submits `read()` -> kernel
  copies data -> "the read is done"

The completion model eliminates one syscall per operation and allows the
kernel to batch operations. The io_uring integration is gated behind unstable
feature flags while the API stabilizes.

## Putting It All Together: A TCP Read

Here is the full path from a `socket.read()` call to data arriving:

![TCP Read Flow](diagrams/28-tcp-read-flow.svg)

## Key Source Files

| File | Purpose |
|---|---|
| `tokio/src/runtime/io/driver.rs` | Core driver: poll loop, event dispatch |
| `tokio/src/runtime/io/scheduled_io.rs` | Per-resource readiness + waiters |
| `tokio/src/runtime/io/registration.rs` | Binds a mio source to a ScheduledIo |
| `tokio/src/runtime/io/registration_set.rs` | Tracks all active registrations |
| `tokio/src/io/poll_evented.rs` | User-facing wrapper for mio sources |
| `tokio/src/io/async_fd.rs` | Generic async wrapper for raw FDs |
| `tokio/src/io/interest.rs` | Interest flags (READABLE, WRITABLE, ...) |
| `tokio/src/io/ready.rs` | Ready state flags |
