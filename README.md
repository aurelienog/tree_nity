*This project has been created as part of the 42 curriculum by oshtohri, aunoguei.*

# treenity — Message queue system

## Table of contents

- [Description](#description)
- [Instructions](#instructions)
- [Architecture](#architecture)
- [IPC choice](#ipc-choice)
- [Data structures](#data-structures)
- [Testing](#testing)
- [Group contributions](#group-contributions)
- [Resources](#resources)

## Description

**treenity** is an in-memory, asynchronous message queue system written in Go (1.18+) that enables decoupled inter-process communication between producers and consumers through named topics.

The project consists of two executables:

- **`./server`**: Central broker process that exposes a PID-scoped main IPC endpoint, manages topics and in-memory message logs, routes messages to subscribed consumers by key prefix, tracks per-consumer committed offsets, and handles graceful shutdown with full IPC cleanup.
- **`./client`**: Command-line utility operating in three modes:
  - **Management**: `create` topics, `list` available topics, and query subscriber metadata with `info`.
  - **Producer**: stream text (`key:body`) or little-endian binary (`--raw`) messages to a topic from `stdin`.
  - **Consumer**: `subscribe` to a topic with optional key-prefix filtering (`--prefix`), custom starting offsets (`--offset`), binary output (`--raw`), offset acknowledgment (`ACK`), and state persistence across reconnections.

## Instructions

### Requirements

- Go 1.18 or later
- Linux / POSIX environment (uses Named Pipes / `mkfifo`)
- `make`

### Compilation

```bash
make        # builds ./server and ./client
make re     # cleans and rebuilds both binaries
make clean  # removes compiled binaries
make test   # runs all unit and race-detector tests (go test -v -race ./...)
```

### Execution

1. **Start the server** (prints its unique IPC identifier to `stdout`):
   ```bash
   ./server
   # Example stdout: /tmp/treenity.server.2645758
   ```

2. **Manage topics**:
   ```bash
   ./client /tmp/treenity.server.2645758 create user_events
   ./client /tmp/treenity.server.2645758 create orders
   ./client /tmp/treenity.server.2645758 list
   # Output: user_events,orders
   ```

3. **Subscribe as a consumer** (in a second terminal or background):
   ```bash
   ./client /tmp/treenity.server.2645758 subscribe user_events client0 --prefix user.create
   # Output: subscribed to user_events
   ```
   Optional flags:
   - `--prefix <prefix>`: deliver only messages whose key starts with `<prefix>` (empty prefix matches all messages).
   - `--offset <N>`: start or replay from offset `N` (defaults to `0` for new consumers, or last committed offset for returning consumers).
   - `--raw`: output messages in little-endian binary format `[offset:int32][keysize:int32][key][valuesize:int32][value]`.

4. **Produce messages**:
   ```bash
   ./client /tmp/treenity.server.2645758 produce user_events
   user.create:{"user":"reach","age":25}
   user.update:{"user":"norminet","age":42}
   user.delete:{"user":"froz","age":24}
   user.create:{"user":"moulinette","age":1337}
   ```
   Use `--raw` to feed back-to-back little-endian binary records `[keysize:int32][key][valuesize:int32][value]` on `stdin`.

5. **Inspect consumer metadata**:
   ```bash
   ./client /tmp/treenity.server.2645758 info client0
   # Output: {"client":"client0","topic":"user_events","offset":4,"prefix":"user.create","ipc":"/tmp/treenity.server.2645758.client0"}
   ```

6. **Graceful shutdown**:
   Send `SIGINT` (`Ctrl+C`) or `SIGTERM` to `./server` or a subscribed `./client`. The server waits up to 5 seconds for pending ACKs, notifies all active consumers to exit cleanly with code `0`, and removes all IPC files.

### Exit codes

Precedence when multiple errors apply: `1 > 3 > 2`.

- `0`: Success
- `1`: General error (invalid arguments, invalid IPC identifier, invalid name format, partial binary record)
- `2`: Topic or client error (missing/duplicate topic, unknown client, duplicate active subscriber)
- `3`: IPC communication error (server disconnection or unreachable endpoint)

## Architecture

### Project layout

```text
tree_nity/
|
├── cmd/
│   ├── server/main.go          # Server executable entry point & signal handling
│   └── client/main.go          # Client executable entry point & exit-code mapping
|
├── internal/
│   ├── config/config.go        # Shared limits (1024B payload, 4096B PIPE_BUF, 5s timeout, exit codes)
│   ├── message/                # Message struct, payload validation, text & little-endian --raw codecs
│   ├── structures/             # Manual HashMap (Separate Chaining) and byte-level Prefix Trie
│   ├── ipc/                    # Internal binary wire protocol, FIFO transport, reply channels & cleanup
│   ├── topic/                  # Topic storage, Topic Manager, and dedicated worker goroutine per topic
│   ├── consumer/               # Server-side Consumer state, Metadata, HashMap-backed Manager, PrefixManager & ACK
│   ├── server/                 # Broker core, request dispatcher, session delivery & graceful shutdown
│   └── client/                 # CLI parsing (Cobra), commands, streaming producer & consumer subscribe
|
├── tests/
│   └── integration_test.go     # End-to-end integration tests
|
├── Makefile
├── .gitignore
├── go.mod
├── go.sum
└── README.md
```

### Component flow

```text
                      CLIENT
                        |
              +---------+---------+
              |                   |
           client              producer
              |                   |
              +---------+---------+
                        |
                       IPC
               (Named Pipes / FIFO)
                        |
                     SERVER
                        |
                     handler
                        |
              +---------+---------+
              |                   |
            topic              consumer
              |                   |
           worker              manager
              |                   |
          messages       +--------+--------+
                         |                 |
                      prefix              ack
                         |                 |
                       Trie             HashMap
                         +--------+--------+
                                  |
                             structures
```

### Server concurrency & Synchronization model

- **Main request loop (`internal/server`)**: Reads framed binary requests from the PID-scoped Main FIFO and routes them to `topic.Manager` and `consumer.ConsumerManager`. The `topic` and `consumer` packages remain decoupled; `server` coordinates both.
- **Dedicated Goroutine per Topic (`internal/topic/worker.go`)**: Every topic owns a dedicated worker goroutine reading from a buffered Go channel (`inbox`). The worker serializes offset assignment (`0, 1, 2...`), appends messages to in-memory storage under `sync.RWMutex`, and invokes the server's delivery callback. A `context.Context` and `sync.WaitGroup` guarantee clean termination on shutdown.
- **Per-Topic prefix routing**: The server maintains one `consumer.PrefixManager` (wrapping a `Trie`) per topic so subscriptions never leak across topics.
- **Ordered replay + Live delivery**: Each connected consumer has an `activeSession` protected by a per-session `sync.Mutex` and a `nextToDeliver` watermark. On subscription, the session lock is held before registering in the topic's `PrefixManager` and released only after historical replay finishes—preventing missed messages, duplicates, or out-of-order delivery under concurrent producers.
- **Shared-State protection**: `ConsumerManager`, `PrefixManager`, `Consumer`, `Topic`, and `TopicManager` use `sync.RWMutex` for safe concurrent reads/writes; shutdown state uses `sync/atomic` and a non-blocking `ackNotify` channel so shutdown exits immediately once all pending ACKs settle (or after 5 seconds).

## IPC choice

We chose **Named Pipes (FIFOs)** over System V and POSIX Message Queues for the following reasons:

1. **Native Go standard library support (Zero CGo)**: Go provides direct access to `syscall.Mkfifo` and `os.OpenFile` without CGo wrappers, keeping builds fast, portable on Linux, and free of external IPC libraries.
2. **Kernel-Guaranteed atomic writes (`PIPE_BUF`)**: On Linux/POSIX, writes to a FIFO of size `<= PIPE_BUF` (4096 bytes) are guaranteed atomic by the kernel. Because our message payload is capped at 1024 bytes, every encoded `Request` packet is serialized into a single `[]byte` buffer validated against 4096 bytes and written in one `Write()` call—preventing interleaving across concurrent clients.
3. **Non-Blocking poll integration**: Opening the Main FIFO with `O_RDWR | O_NONBLOCK` prevents startup blocking and spurious `EOF`s between short-lived clients while integrating with Go's `epoll` netpoller for deadlines. Clients open the Main FIFO with `O_WRONLY | O_NONBLOCK` so a dead/orphan FIFO fails immediately with `ENXIO` (exit code `3`) instead of hanging.

### Bidirectional communication

Because a FIFO is unidirectional, bidirectional communication is achieved with two complementary channels:

- **Temporary Reply-FIFOs (Request/Response)**: For `create`, `list`, `info`, `produce`, and `subscribe`, the client creates a unique reply-FIFO (`/tmp/treenity.reply.<pid>.<seq>`), opens it in `O_RDWR | O_NONBLOCK` before sending the request (eliminating `ENXIO` races), embeds its path in the request, reads the server's length-prefixed response, and removes it on close.
- **Dedicated consumer FIFOs + Main FIFO Back-Channel**: On `subscribe`, the server creates `/tmp/treenity.server.<pid>.<clientID>` and holds it open in `O_RDWR | O_NONBLOCK` to push `OpDeliver` messages and the `OpShutdown` sentinel. The consumer opens it in `O_RDONLY | O_NONBLOCK` (so abrupt server crashes produce immediate `io.EOF` → exit code `3`, while `OpShutdown` exits cleanly with code `0`), and sends `OpAck` (`offset + 1`) and `OpDisconnect` back through the server's Main FIFO.

## Data structures

### Custom client metadata HashMap (`internal/structures/hashmap.go`)

- **Requirement**: Standard library maps are forbidden for client metadata indexing.
- **Design**: Manually implemented hash table using **Separate chaining** (each bucket holds a singly linked list of `Entry` nodes containing `Key`, `Value`, and `Next`) with a byte-level polynomial rolling hash (`h = h*31 + uint32(key[i])`, indexed by `h % capacity`) and **dynamic resizing** (doubles capacity and rehashes when load factor exceeds `0.75`).
- **Operations & Complexity**: `Insert`, `Get`, `Delete`, and `Contains` run in $O(1)$ average time. `ConsumerManager` wraps the HashMap with a `sync.RWMutex` so compound operations (such as checking for duplicates and inserting, or iterating all clients via `All()` on shutdown) remain atomic.

### Prefix matching Trie (`internal/structures/trie.go`)

- **Justification**: A prefix tree (Trie) matches an incoming message key against all registered consumer prefixes in $O(L)$ time—proportional only to the message key length $L$, independent of the total number of subscribed consumers.
- **Byte-Level traversal**: Keys and prefixes are traversed byte-by-byte (`[]byte`) rather than UTF-8 runes, supporting both text and arbitrary binary `--raw` keys without corruption.
- **Multi-Consumer nodes & Pruning**: Each `TrieNode` stores a `Clients []string` slice (supporting multiple consumers on the same prefix) and reuses our custom `HashMap` for child pointers. `Delete` removes only the target client ID and prunes empty branches bottom-up.
- **Direct wildcard handling**: Consumers with an empty prefix (`""`) are stored in a dedicated `Wildcards []string` slice on `Trie` and appended directly to the match result without traversing the tree, matching the specification.

## Testing

All unit tests use Go's native `testing` package and run with the race detector enabled:

```bash
make test
# Equivalent to:
go test -v -race ./...
```

To run only the prefix-matching and data structure tests:

```bash
go test -v -race ./internal/structures/... ./internal/consumer/...
```

Test coverage includes:

- **Prefix matching (`trie_test.go`, `prefix_test.go`)**: Exact matches, partial/overlapping prefixes, non-matches, empty-prefix wildcards, multiple consumers sharing a prefix, arbitrary binary and Unicode keys, deletion with pruning, empty/minimal datasets, a **1,000-prefix large-scale test**, and 100-goroutine concurrency tests.
- **Custom HashMap (`hashmap_test.go`, `manager_test.go`)**: Insertion, updates, forced collision chains (`capacity = 1`), head/middle/tail deletion, and concurrent registration/lookups.
- **Message & Binary codecs (`message_test.go`, `codec_test.go`)**: 1024-byte boundary enforcement, UTF-8 byte counting, defensive copying, text `key:body` parsing with JSON colons, little-endian `--raw` round-trips, and truncation at every byte boundary.
- **IPC, Topics & Server (`fifo_test.go`, `topic_test.go`, `server_test.go`, `shutdown_test.go`)**: 10-client concurrent FIFO stress tests, per-topic worker ordering, cross-topic isolation, replay & reconnection, ACK commitment with skipped prefix offsets, pending-ACK graceful shutdown, timeout shutdown, and FIFO cleanup verification.

## Group contributions

- **`oshtohri`**: Shared configuration (`internal/config`), `Message` model and text/little-endian binary codecs (`internal/message`), internal IPC protocol and Named Pipe transport/cleanup (`internal/ipc`), Topic Manager and per-topic worker goroutines (`internal/topic`), broker server core and graceful shutdown (`cmd/server`, `internal/server`), large-scale Trie test, and project documentation.
- **`aunoguei`**: Custom HashMap with Separate Chaining (`internal/structures/hashmap.go`), byte-level Prefix Trie (`internal/structures/trie.go`), server-side Consumer model, Metadata, HashMap-backed ConsumerManager, PrefixManager and ACK/offset logic (`internal/consumer`), CLI client commands, producer, and consumer executable (`cmd/client`, `internal/client`).

## Resources

### Technical references

- [Conventional Commits 1.0.0 Specification](https://www.conventionalcommits.org/)
- [Linux `pipe(7)` Manual — Pipe capacity & `PIPE_BUF` Atomicity](https://man7.org/linux/man-pages/man7/pipe.7.html)
- [Linux `mkfifo(3)` Manual](https://man7.org/linux/man-pages/man3/mkfifo.3.html)
- [Go documentation — Effective Go & Concurrency](https://go.dev/doc/effective_go)
- [Go `testing` Package & Race detector](https://go.dev/doc/articles/race_detector)
- [Pipes as Conversations: Understanding IPC through Named and Anonymous Pipes in Go](https://medium.com/@caring_smitten_gerbil_914/pipes-as-conversations-understanding-ipc-through-named-and-anonymous-pipes-in-go-7d4aba28d28d)

### Use of AI

AI assistants were used during development as a pair-programming and architectural review tool for:
- Reviewing the project architecture, dependency graph, and compliance with the 42 subject and Git workflow guidelines.
- Analyzing Linux FIFO edge cases (`PIPE_BUF` atomicity, `O_RDWR | O_NONBLOCK`, reply-FIFO bidirectional design) and concurrency patterns.
- Identifying subtle edge cases during code reviews (such as skipped offsets with prefix filters, replay vs. live delivery ordering, and shutdown race conditions).
- Structuring table-driven unit tests and drafting English documentation.

All code, data structures, synchronization logic, and tests were reviewed, verified with `go test -race`, and understood by both authors.
