# asynchronous_web_server

A single-threaded HTTP file server in C for Linux, built around an **epoll event loop**
and a **per-connection state machine**. It serves static files with **zero-copy**
(`sendfile`) and dynamic files with **Linux asynchronous I/O** (`io_submit` / `io_getevents`),
over **non-blocking sockets**.

> The HTTP parser (`src/http-parser`), the socket and epoll helpers (`src/utils`) and the header
> `aws.h` were provided as starter code; the server logic in `src/aws.c` is my implementation.

## How it works

```
                 epoll_wait
                     |
     +---------------+----------------+
     |               |                |
 new client     socket ready     eventfd ready
 (accept, set   (receive request  (async read done:
  O_NONBLOCK)    / send response)  send the buffer)
```

- **One event loop, many clients:** every socket and every async-I/O `eventfd` is registered in a
  single epoll instance, so one thread serves all connections without blocking.
- **State machine per connection:** `RECEIVING_DATA` -> `REQUEST_RECEIVED` -> `SENDING_HEADER`
  -> `SENDING_DATA` / `ASYNC_ONGOING` -> `DATA_SENT` -> `CONNECTION_CLOSED`, with a separate
  `SENDING_404` path for missing files.
- **Static files** (`/static/...`) go straight from the page cache to the socket with `sendfile`,
  without being copied through user space.
- **Dynamic files** (`/dynamic/...`) are read with `io_submit`; completion is signalled through an
  `eventfd` that epoll watches, and the data is then streamed over the non-blocking socket.
- **Responses:** `200 OK` with `Content-Length` for existing files, `404 Not Found` otherwise,
  and `Connection: close` after each transfer.
- **Robustness:** a connection is freed in exactly one place, after its last use, so clients
  that disconnect at any point (before sending a request, mid-transfer) cannot crash the server.
  Every socket operation resumes after `EAGAIN` instead of blocking, and paths containing `..`
  are rejected, so nothing outside `static/` and `dynamic/` is ever served.

## Build and run

Requires `libaio` (`sudo apt install libaio-dev` on Debian/Ubuntu).

```bash
cd src
make
./aws
```

The server listens on port **8888** and serves files relative to the directory it is started from:

```bash
curl -i http://localhost:8888/static/test.dat
curl -i http://localhost:8888/dynamic/test.dat
curl -i http://localhost:8888/static/missing.dat   # 404 Not Found
```
