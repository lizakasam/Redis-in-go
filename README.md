# Redis in Go

A lightweight Redis-compatible server built from scratch in Go. This project implements a subset of the Redis protocol (RESP) and Redis commands to explore TCP networking, in-memory data structures, transactions, streams, authentication, and RDB file loading.

## Features

### String commands
- `PING` and `ECHO`
- `SET`, `GET`, and `INCR`
- Key expiry support through `EX` and `PX` options on `SET`
- `TYPE` and `KEYS *`

### List commands
- `LPUSH` and `RPUSH`
- `LPOP` and `LLEN`
- `LRANGE`
- `BLPOP` with timeout support

### Stream commands
- `XADD` with generated and explicit stream IDs
- `XRANGE`
- `XREAD`, including blocking reads

### Transactions and key watching
- `MULTI`, `EXEC`, and `DISCARD`
- `WATCH` for one or more keys
- `UNWATCH` to clear watched keys
- Transaction abort when a watched key changes, including when a previously non-existent key is created

### Authentication and configuration
- `AUTH`
- `ACL WHOAMI`, `ACL GETUSER`, and `ACL SETUSER` for the default user
- `CONFIG GET` for supported configuration values

### RDB loading
- Loads supported string key/value entries from an RDB file
- Handles selected RDB metadata and expiry opcodes
- Supports integer-encoded strings

## Requirements

- Go 1.27.2 or later
- Optional: `redis-cli` for connecting to and testing the server

## Run locally

The Go module is inside the `app` directory.

```bash
cd app
go run .
```

The server listens on:

```text
127.0.0.1:6379
```

In another terminal, connect using:

```bash
redis-cli -p 6379
```

You can then try commands such as:

```redis
PING
SET greeting "Hello from Go"
GET greeting

RPUSH tasks "learn Go" "build a Redis server"
LRANGE tasks 0 -1

MULTI
SET count 1
INCR count
EXEC

WATCH greeting
UNWATCH
```

## Load an RDB file

The server accepts Redis-style directory and filename flags:

```bash
cd app
go run . --dir /path/to/rdb-directory --dbfilename dump.rdb
```

The RDB loader currently supports a subset of RDB value types and opcodes; it is not a complete implementation of the Redis RDB format.

## Project structure

```text
Redis-in-go/
└── app/
    ├── main.go   # TCP server, RESP command handling, data structures and commands
    ├── rdb.go    # RDB file parsing and loading
    ├── go.mod
    └── go.sum
```

## Notes

This is an educational project and a partial Redis implementation, not a production-ready replacement for Redis. It focuses on understanding how a Redis-like server works internally, including TCP connections, RESP parsing, command execution, transactions, streams, and persistence loading.
