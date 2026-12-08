*This project has been created as part of the 42 curriculum by oshtohri, aunoguei.*

## Table of Contents

- [Description](#description)
- [Instructions](#instructions)
- [Architecture](#architecture)
- [IPC Choice](#ipc-choice)
- [Data Structures](#data-structures)
- [Group Contributions](#group-contributions)
- [Testing](#testing)
- [Resources](#resources)

## Description

## Instructions

## Architecture
```
treenity/
│
├── cmd/
│   ├── server/
│   │   └── main.go
│   │
│   └── client/
│       └── main.go
│
├── internal/
│   │
│   ├── server/
│   │   ├── server.go
│   │   ├── handler.go
│   │   └── shutdown.go
│   │
│   ├── client/
│   │   ├── client.go
│   │   └── commands.go
│   │
│   ├── ipc/
│   │   ├── cleanup.go
│   │   ├── fifo.go
│   │   ├── protocol.go
│   │   └── fifo_test.go
│   │
│   ├── topic/
│   │   ├── topic.go
│   │   ├── manager.go
│   │   ├── worker.go
│   │   └── topic_test.go
│   │
│   ├── message/
│   │   ├── message.go
│   │   ├── codec.go
│   │   └── codec_test.go
│   │
│   ├── consumer/
│   │   ├── consumer.go
│   │   ├── manager.go
│   │   ├── metadata.go
│   │   ├── ack.go
│   │   ├── prefix.go
│   │   ├── ack_test.go
│   │   └── consumer_test.go
│   │
│   ├── producer/
│   │   └── producer.go
│   │
│   ├── structures/
│   │   ├── hashmap.go
│   │   ├── hashmap_test.go
│   │   ├── trie.go
│   │   └── trie_test.go
│   │
│   └── config/
│       └── config.go
│
├── tests/
│   └── integration_test.go
│
├── Makefile
├── go.mod
└── README.md
```

```
                 CLIENTE
                    |
          +---------+---------+
          |                   |
       client              producer
          |                   |
          +---------+---------+
                    |
                   IPC
                    |
          +---------+---------+
          |                   |
        server              handler
          |
    +-----+------+
    |            |
  topic       consumer
    |            |
  worker       manager
    |            |
    |          prefix
    |            |
    +---- structures
```

FASE 1 — Foundation

| ID | Issue | Branch |
|---|---|---|
| 1 | Implement Message structure | `feat/message-structure` |
| 2 | Implement ClientMetadata structure | `feat/client-metadata` |
| 3 | Define IPC request and response protocol | `feat/ipc-protocol` |

FASE 2 — Data Structures

| ID | Issue | Branch |
|---|---|---|
| 4 | Implement custom HashMap | `feat/custom-hashmap` |
| 5 | Implement Trie for prefix matching | `feat/prefix-trie` |

FASE 3 — Topic System

| ID | Issue | Branch |
|---|---|---|
| 6 | Implement Topic structure | `feat/topic-structure` |
| 7 | Implement Topic Manager | `feat/topic-manager` |
| 8 | Implement topic worker goroutines | `feat/topic-workers` |
| 9 | Implement in-memory message storage | `feat/message-storage` |

FASE 4 — IPC Communication

| ID | Issue | Branch |
|---|---|---|
| 10 | Implement server FIFO creation | `feat/server-fifo` |
| 11 | Implement client-server communication | `feat/fifo-communication` |
| 12 | Implement dedicated consumer FIFOs | `feat/consumer-fifo` |
| 13 | Implement IPC cleanup | `feat/ipc-cleanup` |

FASE 5 — Server

| ID | Issue | Branch |
|---|---|---|
| 14 | Implement server initialization | `feat/server-init` |
| 15 | Implement client request handling | `feat/server-handlers` |
| 16 | Integrate Client Manager | `feat/client-manager` |
| 17 | Integrate Topic Manager | `feat/server-topic-integration` |

FASE 6 — Producer

| ID | Issue | Branch |
|---|---|---|
| 18 | Implement producer input parser | `feat/producer-parser` |
| 19 | Implement produce command | `feat/produce-command` |
| 20 | Implement producer message validation | `feat/producer-validation` |
| 21 | Implement message publishing | `feat/message-publishing` |

FASE 7 — Consumer

| ID | Issue | Branch |
|---|---|---|
| 22 | Implement consumer registration | `feat/consumer-registration` |
| 23 | Implement subscribe command | `feat/subscribe-command` |
| 24 | Implement consumer message delivery | `feat/consumer-delivery` |
| 25 | Integrate Trie prefix filtering | `feat/consumer-prefix-filter` |

FASE 8 — Offset Management

| ID | Issue | Branch |
|---|---|---|
| 26 | Implement consumer acknowledgments | `feat/consumer-ack` |
| 27 | Implement offset tracking | `feat/offset-tracking` |
| 28 | Implement consumer reconnection | `feat/consumer-reconnection` |
| 29 | Implement custom offset and replay | `feat/offset-replay` |

FASE 9 — Binary Protocol

| ID | Issue | Branch |
|---|---|---|
| 30 | Implement producer binary codec | `feat/producer-binary-codec` |
| 31 | Implement consumer binary codec | `feat/consumer-binary-codec` |
| 32 | Implement RAW stream parsing | `feat/raw-stream-parser` |

FASE 10 — Shutdown

| ID | Issue | Branch |
|---|---|---|
| 33 | Implement signal handling | `feat/signal-handling` |
| 34 | Implement graceful server shutdown | `feat/graceful-shutdown` |
| 35 | Implement consumer shutdown notification | `feat/consumer-shutdown` |

FASE 11 — Client Management Commands

| ID | Issue | Branch |
|---|---|---|
| 36 | Implement create command | `feat/create-command` |
| 37 | Implement list command | `feat/list-command` |
| 38 | Implement info command | `feat/info-command` |

FASE 12 — Testing e integración

| ID | Issue | Branch |
|---|---|---|
| 39 | Add HashMap unit tests | `test/hashmap-tests` |
| 40 | Add Trie unit tests | `test/trie-tests` |
| 41 | Add Topic unit tests | `test/topic-tests` |
| 42 | Add IPC integration tests | `test/ipc-tests` |
| 43 | Add client command tests | `test/client-tests` |
| 44 | Add end-to-end integration tests | `test/e2e-tests` |
| 45 | Add concurrency and race tests | `test/concurrency-tests` |

## group-contributions

| Colaborador A | Colaborador B |
|---|---|
| Message structure | ClientMetadata |
| Topic structure | HashMap |
| Topic Manager | Trie |
| Topic workers | IPC protocol |
| Server initialization | FIFO communication |
| Server handlers | Client CLI |
| Producer | Consumer |
| Offset tracking | Consumer registration |
| Server shutdown | Consumer shutdown |

## Resources

[Pipes as Conversations](medium.com/@caring_smitten_gerbil_914/pipes-as-conversations-understanding-ipc-through-named-and-anonymous-pipes-in-go-7d4aba28d28d)