# Chapter 10: Networking

Networking is one of Tokio's primary use cases. The `tokio::net` module provides async versions of TCP, UDP, and Unix domain sockets. All networking types are thin wrappers around `mio` types, registered with the I/O driver for readiness-based event notification.

---

## 10.1 TCP

### TcpListener

`TcpListener` binds to a local address and accepts incoming TCP connections.

```rust
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Listening on {}", listener.local_addr()?);

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("New connection from {addr}");

        tokio::spawn(async move {
            handle_connection(socket).await;
        });
    }
}
```

`accept()` is an async method that waits for the I/O driver to signal a readable event on the listening socket. Under the hood, it calls `poll_accept()`, which:

1. Checks readiness with the reactor.
2. Calls `mio::TcpListener::accept()`.
3. If it would block (`WouldBlock`), clears readiness and returns `Pending`.
4. On success, wraps the raw socket in a `TcpStream` and registers it with the reactor.

### TcpStream

`TcpStream` represents an established TCP connection. It implements both `AsyncRead` and `AsyncWrite`.

```rust
use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn handle_connection(mut socket: TcpStream) {
    let mut buf = vec![0u8; 1024];

    loop {
        let n = match socket.read(&mut buf).await {
            Ok(0) => return, // Connection closed
            Ok(n) => n,
            Err(e) => {
                eprintln!("Read error: {e}");
                return;
            }
        };

        // Echo the data back
        if let Err(e) = socket.write_all(&buf[..n]).await {
            eprintln!("Write error: {e}");
            return;
        }
    }
}
```

### TcpSocket

`TcpSocket` provides pre-connection socket configuration. Use it when you need to set socket options before connecting or binding.

```rust
use tokio::net::TcpSocket;

let socket = TcpSocket::new_v4()?;

// Set socket options before binding
socket.set_reuseaddr(true)?;
socket.set_reuseport(true)?;
socket.set_keepalive(true)?;
socket.set_nodelay(true)?;

// Bind and listen
socket.bind("0.0.0.0:8080".parse()?)?;
let listener = socket.listen(1024)?; // backlog of 1024
```

Or for connecting:

```rust
let socket = TcpSocket::new_v4()?;
socket.set_nodelay(true)?;

// Optionally bind to a specific local address
socket.bind("192.168.1.100:0".parse()?)?;

let stream = socket.connect("93.184.216.34:80".parse()?).await?;
```

### Splitting a TcpStream

A common pattern is to read and write concurrently on the same connection. Tokio provides two ways to split a stream:

#### Borrowed Split: `split()`

```rust
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};

async fn proxy(mut stream: TcpStream) -> io::Result<()> {
    let (mut reader, mut writer) = stream.split();

    // reader and writer borrow the stream -- they can be used
    // concurrently but cannot be sent to other tasks
    let mut buf = vec![0u8; 4096];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 { break; }
        writer.write_all(&buf[..n]).await?;
    }
    Ok(())
}
```

`split()` returns borrowed halves (`ReadHalf<'_>` and `WriteHalf<'_>`). They borrow the original stream, so they cannot be sent to separate tasks.

#### Owned Split: `into_split()`

```rust
async fn bidirectional(stream: TcpStream) {
    let (reader, writer) = stream.into_split();

    // Owned halves can be sent to different tasks
    let read_task = tokio::spawn(async move {
        read_loop(reader).await;
    });

    let write_task = tokio::spawn(async move {
        write_loop(writer).await;
    });

    let _ = tokio::join!(read_task, write_task);
}
```

`into_split()` consumes the stream and returns `OwnedReadHalf` and `OwnedWriteHalf`. These are `Send` and can be moved to separate tasks. The halves share ownership of the underlying socket via an `Arc`.

### Echo Server Example

A complete echo server:

```rust
use tokio::net::TcpListener;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;

    loop {
        let (mut socket, addr) = listener.accept().await?;

        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            loop {
                let n = match socket.read(&mut buf).await {
                    Ok(0) => return,
                    Ok(n) => n,
                    Err(_) => return,
                };

                if socket.write_all(&buf[..n]).await.is_err() {
                    return;
                }
            }
        });
    }
}
```

---

## 10.2 UDP

### UdpSocket

`UdpSocket` provides async UDP communication. Unlike TCP, UDP is connectionless and message-oriented.

```rust
use tokio::net::UdpSocket;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:8080").await?;
    let mut buf = [0u8; 1024];

    loop {
        let (len, addr) = socket.recv_from(&mut buf).await?;
        println!("Received {} bytes from {}", len, addr);

        // Echo back
        socket.send_to(&buf[..len], addr).await?;
    }
}
```

### Connected Mode

For communication with a single peer, `connect()` associates a remote address:

```rust
let socket = UdpSocket::bind("0.0.0.0:0").await?;
socket.connect("8.8.8.8:53").await?;

// Now use send/recv instead of send_to/recv_from
socket.send(&dns_query).await?;
let len = socket.recv(&mut buf).await?;
```

Connected mode has two advantages:
1. The kernel filters incoming packets to only those from the connected address.
2. `send()` / `recv()` avoid the overhead of specifying/extracting addresses on every call.

### UDP Echo Server Example

```rust
use tokio::net::UdpSocket;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let socket = UdpSocket::bind("127.0.0.1:9000").await?;
    let mut buf = [0u8; 65535];

    loop {
        let (len, addr) = socket.recv_from(&mut buf).await?;
        let _ = socket.send_to(&buf[..len], addr).await?;
    }
}
```

### Key Methods

| Method | Description |
|--------|-------------|
| `bind(addr)` | Create and bind a socket |
| `connect(addr)` | Associate a remote address |
| `send_to(buf, addr)` | Send datagram to specific address |
| `recv_from(buf)` | Receive datagram, returns (len, sender addr) |
| `send(buf)` | Send to connected address |
| `recv(buf)` | Receive from connected address |
| `peek_from(buf)` | Peek at next datagram without consuming |
| `broadcast()` / `set_broadcast()` | Get/set SO_BROADCAST |
| `multicast_loop_v4()` | Get/set multicast loopback |
| `join_multicast_v4()` | Join a multicast group |

---

## 10.3 Unix Domain Sockets (Unix Only)

Unix domain sockets provide local inter-process communication. They are faster than TCP for same-machine communication because they bypass the network stack.

### UnixListener / UnixStream

```rust
use tokio::net::{UnixListener, UnixStream};

// Server
let listener = UnixListener::bind("/tmp/my_socket.sock")?;

loop {
    let (stream, _addr) = listener.accept().await?;
    tokio::spawn(async move {
        handle_unix_connection(stream).await;
    });
}

// Client
let stream = UnixStream::connect("/tmp/my_socket.sock").await?;
```

`UnixStream` implements `AsyncRead` and `AsyncWrite`, just like `TcpStream`. It supports `split()` and `into_split()` for concurrent read/write.

### UnixDatagram

```rust
use tokio::net::UnixDatagram;

// Bound socket
let socket = UnixDatagram::bind("/tmp/my_dgram.sock")?;
socket.send_to(b"hello", "/tmp/other.sock").await?;

// Unbound socket (for sending only)
let socket = UnixDatagram::unbound()?;
socket.send_to(b"hello", "/tmp/server.sock").await?;

// Pair of connected sockets (useful for parent/child IPC)
let (sock1, sock2) = UnixDatagram::pair()?;
sock1.send(b"hello").await?;
let mut buf = [0u8; 1024];
let len = sock2.recv(&mut buf).await?;
```

### Peer Credentials

Unix sockets can query the credentials of the connected peer:

```rust
use tokio::net::UnixStream;

let (sock1, _sock2) = UnixStream::pair()?;

let cred = sock1.peer_cred()?;
println!("Peer PID: {:?}", cred.pid());
println!("Peer UID: {}", cred.uid());
println!("Peer GID: {}", cred.gid());
```

This is useful for authentication in local services -- you can verify that the connecting process is running as the expected user.

---

## 10.4 Windows Named Pipes

On Windows, Tokio provides named pipe support for inter-process communication:

```rust
use tokio::net::windows::named_pipe::{ServerOptions, ClientOptions};

// Server
let server = ServerOptions::new()
    .first_pipe_instance(true)
    .create(r"\\.\pipe\my_pipe")?;

server.connect().await?; // Wait for a client

// Client
let client = ClientOptions::new()
    .open(r"\\.\pipe\my_pipe")?;
```

### ServerOptions

```rust
ServerOptions::new()
    .first_pipe_instance(true)    // First instance of this pipe name
    .max_instances(5)             // Max concurrent connections
    .in_buffer_size(4096)         // Input buffer size
    .out_buffer_size(4096)        // Output buffer size
    .create(pipe_name)?;
```

### Multi-Client Server Pattern

```rust
use tokio::net::windows::named_pipe::ServerOptions;

let pipe_name = r"\\.\pipe\my_service";

// Create the first instance
let mut server = ServerOptions::new()
    .first_pipe_instance(true)
    .create(pipe_name)?;

loop {
    // Wait for a client to connect
    server.connect().await?;

    // Hand off this connection and create a new server instance
    let connected = server;
    server = ServerOptions::new().create(pipe_name)?;

    tokio::spawn(async move {
        handle_pipe_client(connected).await;
    });
}
```

---

## 10.5 How Networking Connects to the I/O Driver

All networking types follow the same pattern for integration with Tokio's I/O driver (reactor):

### Registration

When a socket is created (e.g., `TcpListener::bind()`), it is:
1. Created as a `mio` type (e.g., `mio::net::TcpListener`).
2. Set to non-blocking mode.
3. Wrapped in a `PollEvented<T>`, which registers the socket with the reactor.

```
 TcpStream
   └── PollEvented<mio::net::TcpStream>
         ├── mio socket (the actual fd)
         └── Registration (reactor token + readiness cache)
```

### Readiness-Based I/O

All async I/O operations follow the readiness pattern:

```rust
// Pseudocode for TcpStream::read()
fn poll_read(cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<io::Result<usize>> {
    loop {
        // 1. Check if the socket is readable
        ready!(self.poll_read_ready(cx))?;

        // 2. Attempt the non-blocking read
        match self.mio_socket.read(buf) {
            Ok(n) => return Poll::Ready(Ok(n)),
            Err(ref e) if e.kind() == WouldBlock => {
                // 3. Not actually ready -- clear readiness and retry
                self.clear_read_readiness();
                continue;
            }
            Err(e) => return Poll::Ready(Err(e)),
        }
    }
}
```

The `poll_read_ready()` / `poll_write_ready()` methods check the reactor's readiness cache. If the socket is not ready, the task's waker is registered with the reactor, and the task yields. When the OS signals that the socket is ready (via epoll/kqueue/IOCP), the reactor wakes the task.

### Interest Registration

Each socket is registered with the reactor for specific interests:

```rust
// TCP listener needs read interest (for accept)
Interest::READABLE

// TCP stream needs both (for read and write)
Interest::READABLE | Interest::WRITABLE

// UDP socket needs both
Interest::READABLE | Interest::WRITABLE
```

When readiness is consumed (a successful read clears read readiness), the reactor automatically re-arms the interest for the next event.

---

## 10.6 Common Patterns

### Accept Loop with Per-Connection Tasks

The standard pattern for TCP servers:

```rust
use tokio::net::TcpListener;

async fn run_server(listener: TcpListener) {
    loop {
        match listener.accept().await {
            Ok((socket, addr)) => {
                tokio::spawn(async move {
                    if let Err(e) = handle_connection(socket).await {
                        eprintln!("Error handling {addr}: {e}");
                    }
                });
            }
            Err(e) => {
                eprintln!("Accept error: {e}");
                // Backoff on transient errors (too many open files, etc.)
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}
```

### Graceful Shutdown with Broadcast Channel

```rust
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::signal;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    let (shutdown_tx, _) = broadcast::channel::<()>(1);

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (socket, _) = result?;
                let mut shutdown_rx = shutdown_tx.subscribe();

                tokio::spawn(async move {
                    tokio::select! {
                        _ = handle_connection(socket) => {}
                        _ = shutdown_rx.recv() => {
                            // Clean up and exit
                        }
                    }
                });
            }
            _ = signal::ctrl_c() => {
                println!("Shutting down...");
                drop(shutdown_tx); // All receivers get Closed error
                break;
            }
        }
    }

    Ok(())
}
```

### Connection Pooling

A simple connection pool using a semaphore and a channel:

```rust
use tokio::sync::{mpsc, Semaphore};
use tokio::net::TcpStream;
use std::sync::Arc;

struct ConnectionPool {
    connections: mpsc::Sender<TcpStream>,
    available: mpsc::Receiver<TcpStream>,
    semaphore: Arc<Semaphore>,
}

impl ConnectionPool {
    async fn new(addr: &str, max_conns: usize) -> std::io::Result<Self> {
        let semaphore = Arc::new(Semaphore::new(max_conns));
        let (tx, rx) = mpsc::channel(max_conns);

        // Pre-create connections
        for _ in 0..max_conns {
            let conn = TcpStream::connect(addr).await?;
            tx.send(conn).await.unwrap();
        }

        Ok(Self {
            connections: tx,
            available: rx,
            semaphore,
        })
    }

    async fn get(&mut self) -> TcpStream {
        // Wait for an available connection
        self.available.recv().await.unwrap()
    }

    async fn put(&self, conn: TcpStream) {
        // Return connection to the pool
        let _ = self.connections.send(conn).await;
    }
}
```

### Bidirectional Copy

Copy data between two streams (e.g., for proxying):

```rust
use tokio::io;
use tokio::net::TcpStream;

async fn proxy(client: TcpStream, server: TcpStream) -> io::Result<()> {
    let (mut client_reader, mut client_writer) = client.into_split();
    let (mut server_reader, mut server_writer) = server.into_split();

    let client_to_server = tokio::spawn(async move {
        io::copy(&mut client_reader, &mut server_writer).await
    });

    let server_to_client = tokio::spawn(async move {
        io::copy(&mut server_reader, &mut client_writer).await
    });

    let (r1, r2) = tokio::join!(client_to_server, server_to_client);
    r1??;
    r2??;
    Ok(())
}
```

---

## 10.7 Key Source Files

| File | Contents |
|------|----------|
| `tokio/src/net/tcp/listener.rs` | `TcpListener`: bind, accept |
| `tokio/src/net/tcp/stream.rs` | `TcpStream`: connected socket with AsyncRead/AsyncWrite |
| `tokio/src/net/tcp/socket.rs` | `TcpSocket`: pre-connection configuration |
| `tokio/src/net/tcp/split.rs` | Borrowed split (`ReadHalf`, `WriteHalf`) |
| `tokio/src/net/tcp/split_owned.rs` | Owned split (`OwnedReadHalf`, `OwnedWriteHalf`) |
| `tokio/src/net/udp.rs` | `UdpSocket` implementation |
| `tokio/src/net/unix/listener.rs` | `UnixListener` (Unix only) |
| `tokio/src/net/unix/stream.rs` | `UnixStream` (Unix only) |
| `tokio/src/net/unix/datagram/` | `UnixDatagram` (Unix only) |
| `tokio/src/net/unix/ucred.rs` | Peer credentials (Unix only) |
| `tokio/src/net/addr.rs` | `ToSocketAddrs` async resolution |
| `tokio/src/io/poll_evented.rs` | `PollEvented<T>` reactor integration wrapper |
