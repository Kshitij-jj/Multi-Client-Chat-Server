# Multi-Client Chat Server

A non-blocking, event-driven chat server written in C using Linux `epoll` with edge-triggered notifications. Clients connect via TCP, send newline-delimited messages, and every message is broadcast to all other connected clients in real time.

## Architecture

```
┌─────────┐    ┌─────────┐    ┌─────────┐
│ Client A │    │ Client B │    │ Client C │
└────┬─────┘    └────┬─────┘    └────┬─────┘
     │               │               │
     └───────┬───────┴───────┬───────┘
             │   TCP sockets │
        ┌────▼───────────────▼────┐
        │   epoll (edge-triggered) │
        │                          │
        │  ┌────────────────────┐  │
        │  │   shared_buf[64K]  │  │  ← single shared circular buffer
        │  │   (compaction-based)│  │
        │  └────────────────────┘  │
        │                          │
        │  clients[] roster (100)  │  ← per-client pos, inlen, buf
        │  stall-timeout sweep     │
        └──────────────────────────┘
```

### Key design decisions

| Decision | Rationale |
|----------|-----------|
| **Edge-triggered epoll** | Avoids redundant wakeups; each event is handled by draining the socket in a loop until `EAGAIN`. |
| **Single shared buffer with compaction** | All complete messages land in one 64 KB buffer. Each client tracks its own read position (`pos`). When the buffer runs out of tail space, consumed data is shifted left and all positions are adjusted. |
| **Per-client input buffer** | Each client has a 1 KB `buf[]` for accumulating partial lines. Complete lines (terminated by `\n`) are extracted into the shared buffer. |
| **Stall-timeout sweep** | Every second, the server scans all clients. Any client that hasn't made read/write progress in 10 seconds is dropped, preventing a single slow consumer from blocking the shared buffer. |
| **`SIGPIPE` ignored** | A disconnecting client mid-write won't crash the server. |

## Building

Requires Linux (or a POSIX-compatible environment like WSL/MSYS2) and GCC.

```bash
gcc -Wall -Wextra -std=c11 -I../lib/include server.c ../lib/src/*.c -o chat_srv -lrt
```

## Usage

```bash
# Start the server on port 12345
./chat_srv 12345

# In separate terminals, connect with netcat
nc 127.0.0.1 12345    # Client A
nc 127.0.0.1 12345    # Client B
```

Type a line in Client A and press Enter — it appears in Client B, and vice versa.

## What I built vs. where I got help

I want to be transparent about how this project came together.

### What I did myself

- Designed the initial server structure from scratch — socket creation, `SO_REUSEADDR`, non-blocking I/O via `fcntl`, and the `epoll` event loop skeleton.
- Wrote all the helper functions: `set_nonblocking`, `create_listner`, `add_to_epoll_instance`, `remove_client`, `update_events`.
- Implemented the listener handler (`handel_listner`) with the accept loop, `EAGAIN`/`EINTR` handling, and the edge-triggered drain pattern.
- Implemented the read handler (`handel_read`) that fills a per-client input buffer until `EAGAIN` or buffer-full.
- Designed the `Record` struct with `fd`, `pos`, `inlen`, `buf`, and `last_progress` fields.
- Came up with the `extract_to_buffer` function to pull complete newline-delimited lines from the client buffer into a shared buffer.
- Defined the constants (`SHARED_CAP`, `BACKLOG_LIMIT`, `STALL_TIMEOUT`, `MAX_SERVICE`) with the intent to implement back-pressure and idle-client detection.

### Where I got stuck

- **The shared buffer wrap-around problem.** When `write_end` approaches the end of `shared_buf` and a message doesn't fit in the remaining tail space, I couldn't figure out how to handle the split cleanly. I went back and forth between circular buffer wrap-around and compaction, and the edge cases kept tripping me up.
- **Broadcasting to other clients.** I had the `EPOLLOUT` branch in the event loop but left it empty — I wasn't sure how to track which clients need data, how to handle partial `write()` calls, and how to correctly disable `EPOLLOUT` once a client catches up.
- **Subtle bugs accumulating.** Double-frees from calling `free(record)` after `remove_client` (which already frees), `char_index` scanning past the buffer because it looked for `'\0'` instead of respecting `inlen`, mismatched variable names (`client_cnt` vs `client_count`), the event loop running only once, etc. Each fix seemed to introduce another issue.

### Where I used AI assistance

I used an AI coding assistant to help me:

- **Debug the accumulated issues** — it did a systematic audit of the file and identified compile errors, double-frees, and logic bugs I'd missed.
- **Understand the circular buffer design** — through a back-and-forth discussion about monotonic counters vs. wrapped indices, sacrifice-a-slot, and compaction trade-offs. I ultimately chose compaction because it felt more intuitive to me.
- **Implement the write side** — the `handle_write` function, `wake_writers`, and `sweep_stale_clients` were written with AI help after I'd spent time trying to figure out the EPOLLOUT flow on my own.
- **Polish the final version** — separating the listener from the client roster, adding `SIGPIPE` handling, `EPOLLERR`/`EPOLLHUP` checks, and the protocol-violation detection (dropping clients that send lines longer than `BUF_SPACE`).

The core architecture, the choice of epoll with edge-triggering, the per-client input buffer design, and the initial implementation were mine. The debugging, the shared-buffer strategy, and the broadcast/write logic were completed with AI assistance.

## File structure

```
chat_server/
├── server.c          # The complete server source
├── chat_srv          # Compiled binary (Linux)
└── README.md         # This file

../lib/
├── include/
│   ├── mylib_common.h             # Common types (u8, u16, etc.) and macros
│   └── mylib_error_functions.h    # Error printing/exit helpers
└── src/
    └── ...                        # Library implementation files
```

## Limitations & future work

- **Linux only** — uses `epoll`, which is not available on macOS (`kqueue`) or Windows (`IOCP`).
- **Localhost only** — binds to `127.0.0.1`. Change to `INADDR_ANY` for network-wide access.
- **No authentication or encryption** — plaintext TCP only.
- **No message framing beyond newlines** — binary data or lines longer than 1024 bytes will cause the client to be dropped.
- **Single-threaded** — fine for ~100 clients, but won't scale to thousands without a thread pool or `io_uring`.

## License

This project is for educational purposes.
