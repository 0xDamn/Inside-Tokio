# Chapter 11: Macros & Utilities

Tokio's ecosystem includes several crates that provide macros, stream utilities, codec frameworks, and testing tools. This chapter covers the procedural macros that bootstrap the runtime, the declarative macros for concurrent control flow, and the utility crates that round out the toolkit.

---

## 11.1 Procedural Macros (tokio-macros)

The `tokio-macros` crate (in `tokio-macros/`) provides the `#[tokio::main]` and `#[tokio::test]` attributes. These are proc-macros that generate the runtime bootstrap boilerplate.

### #[tokio::main]

Transforms an `async fn main()` into a synchronous entry point that creates a runtime and blocks on the future.

```rust
#[tokio::main]
async fn main() {
    println!("Hello from Tokio!");
}
```

Expands to:

```rust
fn main() {
    let body = async {
        println!("Hello from Tokio!");
    };
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed building the Runtime")
        .block_on(body)
}
```

### Configuration Options

```rust
// Single-threaded runtime
#[tokio::main(flavor = "current_thread")]
async fn main() {
    // Uses CurrentThread scheduler
}

// Custom worker thread count
#[tokio::main(worker_threads = 2)]
async fn main() {
    // Uses MultiThread scheduler with 2 workers
}

// Start with time paused (useful for deterministic timing)
#[tokio::main(start_paused = true)]
async fn main() {
    // tokio::time::sleep advances instantly
}
```

The `flavor` parameter maps to:
- `"multi_thread"` (default) -- `Builder::new_multi_thread()`
- `"current_thread"` -- `Builder::new_current_thread()`

### #[tokio::test]

Same transformation, but for test functions:

```rust
#[tokio::test]
async fn test_something() {
    let result = async_function().await;
    assert_eq!(result, 42);
}
```

Expands to:

```rust
#[test]
fn test_something() {
    let body = async {
        let result = async_function().await;
        assert_eq!(result, 42);
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("Failed building the Runtime")
        .block_on(body)
}
```

Note: `#[tokio::test]` defaults to `current_thread` flavor (unlike `#[tokio::main]` which defaults to `multi_thread`). This is deliberate -- single-threaded tests are more deterministic and easier to debug.

```rust
// Multi-threaded test
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_concurrent() {
    // ...
}

// Test with paused time
#[tokio::test(start_paused = true)]
async fn test_timing() {
    let start = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(100)).await;
    // Elapsed is exactly 100 seconds (time is simulated)
    assert_eq!(start.elapsed(), Duration::from_secs(100));
}
```

---

## 11.2 select! Macro

The `select!` macro waits on multiple async expressions simultaneously and runs the handler for the first one to complete. Unselected branches are cancelled (their futures are dropped).

### Basic Syntax

```rust
use tokio::time::{sleep, Duration};

tokio::select! {
    val = async_operation_1() => {
        println!("Operation 1 completed with {val:?}");
    }
    val = async_operation_2() => {
        println!("Operation 2 completed with {val:?}");
    }
}
```

### Branch Syntax

Each branch follows the pattern:

```
<pattern> = <async expression> => <handler>,
```

The pattern can include guards:

```rust
tokio::select! {
    Some(val) = rx.recv() => {
        println!("Received: {val}");
    }
    result = operation(), if condition => {
        // Only polled if `condition` is true
    }
    else => {
        // Runs if all branches are disabled or return None
    }
}
```

### Biased Mode

By default, `select!` randomly shuffles the order in which branches are polled (to ensure fairness). Use `biased` to poll in source order:

```rust
tokio::select! {
    biased;

    // This branch is checked first every time
    _ = shutdown_rx.recv() => {
        println!("Shutdown signal received");
        return;
    }
    // This branch is checked second
    msg = rx.recv() => {
        handle(msg);
    }
}
```

Biased mode is useful when you want to prioritize certain events (e.g., always check for shutdown before processing work).

### Cancellation

When one branch completes, all other branches' futures are **dropped**. This is safe but has implications:

```rust
let mut buf = vec![0u8; 1024];

// CAREFUL: if the timeout fires, the read future is dropped.
// If the read had partially filled `buf`, that progress is lost.
tokio::select! {
    result = socket.read(&mut buf) => {
        // Use result
    }
    _ = tokio::time::sleep(Duration::from_secs(5)) => {
        println!("Timeout!");
    }
}
```

### Common Patterns

#### Timeout

```rust
use tokio::time::{timeout, Duration};

// Using the timeout() function (simpler for single futures)
let result = timeout(Duration::from_secs(5), async_operation()).await;
match result {
    Ok(value) => println!("Got {value:?}"),
    Err(_) => println!("Timed out"),
}

// Using select! (more flexible)
tokio::select! {
    result = async_operation() => handle(result),
    _ = sleep(Duration::from_secs(5)) => println!("Timed out"),
}
```

#### Shutdown Signal

```rust
async fn run(mut shutdown: tokio::sync::broadcast::Receiver<()>) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            _ = interval.tick() => {
                do_periodic_work().await;
            }
            _ = shutdown.recv() => {
                println!("Shutting down");
                break;
            }
        }
    }
}
```

#### Handling Multiple Channels

```rust
async fn multiplex(
    mut rx1: mpsc::Receiver<Event>,
    mut rx2: mpsc::Receiver<Event>,
    tx: mpsc::Sender<Event>,
) {
    loop {
        let event = tokio::select! {
            Some(e) = rx1.recv() => e,
            Some(e) = rx2.recv() => e,
            else => break, // Both channels closed
        };
        tx.send(event).await.unwrap();
    }
}
```

---

## 11.3 join! and try_join! Macros

### join!

Run multiple futures concurrently and wait for all of them to complete:

```rust
use tokio::join;

async fn fetch_data() -> (User, Posts, Comments) {
    let (user, posts, comments) = join!(
        fetch_user(user_id),
        fetch_posts(user_id),
        fetch_comments(user_id),
    );
    (user, posts, comments)
}
```

All three fetches run concurrently on the same task. `join!` returns a tuple of all results once every future has completed.

**Important**: Unlike `select!`, `join!` does not cancel futures. If one future panics, the others still run to completion.

### try_join!

Like `join!`, but short-circuits on the first `Err`:

```rust
use tokio::try_join;

async fn fetch_data() -> Result<(User, Posts), Error> {
    let (user, posts) = try_join!(
        fetch_user(user_id),
        fetch_posts(user_id),
    )?;
    Ok((user, posts))
}
```

If `fetch_user` returns an `Err`, `fetch_posts` is cancelled immediately and the error is returned.

### Comparison

| Macro | Cancellation | Error handling | Return type |
|-------|-------------|----------------|-------------|
| `join!` | None -- waits for all | N/A -- returns all values | Tuple of values |
| `try_join!` | Cancels remaining on first Err | Short-circuits | Result<Tuple> |

---

## 11.4 pin! Macro

The `pin!` macro pins a future to the stack, allowing it to be used with APIs that require `Pin<&mut F>`:

```rust
use tokio::pin;

async fn my_async_fn() -> i32 { 42 }

let future = my_async_fn();
pin!(future);

// Now `future` is Pin<&mut impl Future<Output = i32>>
// This is required by select! for non-Unpin futures
(&mut future).await;
```

This is commonly used in loops with `select!`:

```rust
let operation = some_async_operation();
pin!(operation);

loop {
    tokio::select! {
        result = &mut operation => {
            // operation completed
            break;
        }
        _ = tokio::time::sleep(Duration::from_secs(1)) => {
            println!("Still waiting...");
        }
    }
}
```

Without `pin!`, the future would be moved into `select!` on the first iteration, causing a compile error on subsequent iterations.

---

## 11.5 tokio-stream Crate

The `tokio-stream` crate provides the `Stream` trait (the async equivalent of `Iterator`) and a rich set of adaptors.

### StreamExt Trait

```rust
use tokio_stream::{self as stream, StreamExt};

let mut stream = stream::iter(vec![1, 2, 3, 4, 5]);

// Map
let doubled: Vec<_> = stream.map(|x| x * 2).collect().await;
assert_eq!(doubled, vec![2, 4, 6, 8, 10]);

// Filter
let mut stream = stream::iter(1..=10);
let evens: Vec<_> = stream.filter(|x| x % 2 == 0).collect().await;

// Take
let mut stream = stream::iter(1..=100);
let first_five: Vec<_> = stream.take(5).collect().await;

// Timeout each element
use std::time::Duration;
let mut stream = some_stream().timeout(Duration::from_secs(5));
while let Some(result) = stream.next().await {
    match result {
        Ok(item) => process(item),
        Err(_elapsed) => println!("Stream item timed out"),
    }
}
```

### Key Adaptors

| Adaptor | Description |
|---------|-------------|
| `map(f)` | Transform each element |
| `filter(f)` | Keep elements matching predicate |
| `filter_map(f)` | Filter and map in one step |
| `take(n)` | Take first N elements |
| `take_while(f)` | Take while predicate holds |
| `skip(n)` | Skip first N elements |
| `merge(other)` | Interleave two streams |
| `chain(other)` | Append another stream |
| `chunks_timeout(n, dur)` | Batch elements by count or time |
| `throttle(dur)` | Rate-limit element production |
| `collect::<T>()` | Collect into a container |
| `fold(init, f)` | Reduce to a single value |

### StreamMap

Dynamically add and remove streams, receiving items tagged with their key:

```rust
use tokio_stream::StreamMap;
use tokio::sync::mpsc;

let mut map = StreamMap::new();

let (tx1, rx1) = mpsc::channel::<String>(10);
let (tx2, rx2) = mpsc::channel::<String>(10);

map.insert("source_1", tokio_stream::wrappers::ReceiverStream::new(rx1));
map.insert("source_2", tokio_stream::wrappers::ReceiverStream::new(rx2));

while let Some((key, value)) = map.next().await {
    println!("From {key}: {value}");
}
```

### Wrapper Types

Convert Tokio types into `Stream`:

| Wrapper | Source Type |
|---------|------------|
| `ReceiverStream` | `mpsc::Receiver<T>` |
| `UnboundedReceiverStream` | `mpsc::UnboundedReceiver<T>` |
| `BroadcastStream` | `broadcast::Receiver<T>` |
| `WatchStream` | `watch::Receiver<T>` |
| `IntervalStream` | `time::Interval` |
| `ReadDirStream` | `fs::ReadDir` |

```rust
use tokio_stream::wrappers::BroadcastStream;
use tokio::sync::broadcast;

let (tx, rx) = broadcast::channel::<String>(16);
let mut stream = BroadcastStream::new(rx);

while let Some(Ok(msg)) = stream.next().await {
    println!("Broadcast: {msg}");
}
```

---

## 11.6 tokio-util Crate

The `tokio-util` crate provides higher-level abstractions built on Tokio.

### Codec Framework

The codec framework provides a structured way to transform byte streams into message streams (framing). This is essential for implementing protocols.

#### Core Traits

```rust
pub trait Decoder {
    type Item;
    type Error: From<io::Error>;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error>;
}

pub trait Encoder<Item> {
    type Error: From<io::Error>;

    fn encode(&mut self, item: Item, dst: &mut BytesMut) -> Result<(), Self::Error>;
}
```

#### FramedRead / FramedWrite / Framed

```rust
use tokio_util::codec::{FramedRead, FramedWrite, LinesCodec};
use tokio::net::TcpStream;
use tokio_stream::StreamExt;
use futures::SinkExt;

async fn handle(stream: TcpStream) {
    let (reader, writer) = stream.into_split();

    let mut lines_in = FramedRead::new(reader, LinesCodec::new());
    let mut lines_out = FramedWrite::new(writer, LinesCodec::new());

    while let Some(Ok(line)) = lines_in.next().await {
        println!("Received: {line}");
        lines_out.send(format!("Echo: {line}")).await.unwrap();
    }
}
```

#### Built-in Codecs

| Codec | Description |
|-------|-------------|
| `BytesCodec` | Raw bytes -- no framing |
| `LinesCodec` | Newline-delimited text |
| `LengthDelimitedCodec` | Length-prefixed binary frames |
| `AnyDelimiterCodec` | Custom delimiter-separated text |

#### Custom Codec Example

```rust
use tokio_util::codec::{Decoder, Encoder};
use bytes::{BytesMut, Buf, BufMut};

struct U32Codec;

impl Decoder for U32Codec {
    type Item = u32;
    type Error = std::io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<u32>, Self::Error> {
        if src.len() < 4 {
            return Ok(None); // Not enough data yet
        }
        let value = src.get_u32();
        Ok(Some(value))
    }
}

impl Encoder<u32> for U32Codec {
    type Error = std::io::Error;

    fn encode(&mut self, item: u32, dst: &mut BytesMut) -> Result<(), Self::Error> {
        dst.put_u32(item);
        Ok(())
    }
}
```

### CancellationToken

A cooperative cancellation mechanism for task trees:

```rust
use tokio_util::sync::CancellationToken;

let token = CancellationToken::new();

// Child token -- cancelled when parent is cancelled
let child_token = token.child_token();

let token_clone = token.clone();
tokio::spawn(async move {
    tokio::select! {
        _ = do_work() => {}
        _ = token_clone.cancelled() => {
            println!("Task cancelled");
        }
    }
});

// Cancel all tasks holding this token (and children)
token.cancel();
```

`CancellationToken` supports a hierarchy: cancelling a parent token automatically cancels all child tokens. This models structured concurrency.

### TaskTracker

Track a set of spawned tasks and wait for them all to complete:

```rust
use tokio_util::task::TaskTracker;

let tracker = TaskTracker::new();

for i in 0..10 {
    tracker.spawn(async move {
        do_work(i).await;
    });
}

// Signal that no more tasks will be added
tracker.close();

// Wait for all tracked tasks to finish
tracker.wait().await;
println!("All tasks completed");
```

### JoinMap

A map of spawned tasks indexed by key, with the ability to receive results as tasks complete:

```rust
use tokio_util::task::JoinMap;

let mut map = JoinMap::new();

// Spawn tasks with string keys
map.spawn("user_fetch", async { fetch_user().await });
map.spawn("post_fetch", async { fetch_posts().await });

// Receive results as they complete
while let Some((key, result)) = map.join_next().await {
    match result {
        Ok(value) => println!("{key} completed: {value:?}"),
        Err(e) => println!("{key} panicked: {e}"),
    }
}
```

### Other Utilities

| Type | Description |
|------|-------------|
| `ReusableBoxFuture` | A reusable `Pin<Box<dyn Future>>` to avoid re-allocation |
| `PollSender` | Wraps `mpsc::Sender` as a `Sink` |
| `PollSemaphore` | Wraps `Semaphore` for poll-based usage |
| `DropGuard` | Cancels a `CancellationToken` on drop |

---

## 11.7 tokio-test Crate

The `tokio-test` crate provides utilities for testing async code.

### block_on()

Run a future synchronously, useful in non-async test contexts:

```rust
use tokio_test::block_on;

#[test]
fn test_sync() {
    let result = block_on(async {
        async_function().await
    });
    assert_eq!(result, 42);
}
```

### Assertion Macros

```rust
use tokio_test::{assert_ready, assert_pending, assert_ok, assert_err};
use std::task::Poll;

// assert_ready! -- unwraps Poll::Ready
let poll: Poll<i32> = Poll::Ready(42);
let value = assert_ready!(poll); // Returns 42

// assert_pending! -- asserts Poll::Pending
let poll: Poll<i32> = Poll::Pending;
assert_pending!(poll);

// assert_ok! -- unwraps Result::Ok
let result: Result<i32, &str> = Ok(42);
let value = assert_ok!(result);

// assert_err! -- unwraps Result::Err
let result: Result<i32, &str> = Err("fail");
let error = assert_err!(result);
```

### Mock I/O

`tokio-test` provides mock `AsyncRead` / `AsyncWrite` implementations for testing codecs and protocols without real sockets:

```rust
use tokio_test::io::Builder;
use tokio::io::AsyncReadExt;

#[tokio::test]
async fn test_read() {
    let mut mock = Builder::new()
        .read(b"hello ")
        .read(b"world")
        .build();

    let mut buf = vec![0u8; 11];
    mock.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hello world");
}
```

---

## 11.8 Key Source Files

| File | Contents |
|------|----------|
| `tokio-macros/src/lib.rs` | Entry point for proc-macros |
| `tokio-macros/src/entry.rs` | `#[tokio::main]` and `#[tokio::test]` expansion logic |
| `tokio-macros/src/select.rs` | `select!` proc-macro support |
| `tokio/src/macros/select.rs` | `select!` declarative macro implementation |
| `tokio/src/macros/join.rs` | `join!` macro |
| `tokio/src/macros/try_join.rs` | `try_join!` macro |
| `tokio/src/macros/pin.rs` | `pin!` macro |
| `tokio-stream/src/lib.rs` | Stream trait re-export and adaptor module |
| `tokio-stream/src/stream_ext.rs` | `StreamExt` trait with all adaptors |
| `tokio-stream/src/stream_map.rs` | `StreamMap` implementation |
| `tokio-stream/src/wrappers/` | Wrapper types (ReceiverStream, BroadcastStream, etc.) |
| `tokio-util/src/codec/` | Codec framework: Decoder, Encoder, Framed* |
| `tokio-util/src/sync/cancellation_token.rs` | `CancellationToken` |
| `tokio-util/src/task/tracker.rs` | `TaskTracker` |
| `tokio-util/src/task/join_map.rs` | `JoinMap` |
| `tokio-test/src/lib.rs` | Test utilities and assertion macros |
| `tokio-test/src/io.rs` | Mock I/O builder |
