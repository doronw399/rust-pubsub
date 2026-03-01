# Concurrency Model

## Overview

This framework implements a **single-threaded, non-reentrant actor-style
execution model per executor**, with cross-thread message routing provided by a
shared router.

Each executor represents an independent event loop.  Subscribers attached to an
executor behave like lightweight actors sharing the same thread.

---

## Core Guarantees

### 1. Non-Blocking Publish

Publishing a message:

- Never blocks.
- Never waits for queue capacity.
- Never deadlocks the executor.

This guarantee holds even when publishing to the same executor that is currently
executing.

This is achieved by using unbounded message queues.

---

### 2. Per-Executor Sequential Dispatch

Each executor:

- Processes one message at a time.
- Invokes subscribers sequentially.
- Does not invoke subscribers concurrently.

This guarantees:

- No concurrent access to subscriber state.
- No need for internal locking inside subscribers (unless explicitly shared
  across threads).

---

### 3. Non-Reentrant Subscriber Invocation

Subscribers are never invoked reentrantly.

If a subscriber publishes a message that targets the same executor:

- The message is enqueued.
- It will only be processed after the current message finishes.

This preserves:

- Deterministic execution
- Simplicity of reasoning
- Absence of nested dispatch cycles

---

### 4. FIFO Ordering (Per Executor)

Within a single executor:

- Messages are processed in FIFO order.
- For a given message type, subscribers are invoked in subscription order.

No ordering guarantees are made across different executors.

---

### 5. Progress Guarantee (No Internal Deadlock)

The framework guarantees internal liveness:

- Publishing cannot block.
- Executors cannot deadlock due to back-pressure.
- Self-publishing is safe.

Deadlock can only occur if introduced by user code (e.g., external blocking
calls).

---

## Usage Assumptions

Executors are single-threaded and process messages sequentially.  Subscribers
are invoked one at a time, non-reentrantly.

To ensure correct operation:

- **Do not perform blocking operations** inside a subscriber.
  - Examples: `std::thread::sleep`, synchronous I/O, or waiting on a mutex held
    by another thread.
- **Avoid long-running CPU-bound computations** inside a subscriber.
- If heavy or blocking work is required:
  - Offload it to another thread.
  - Spawn a Tokio task (when using `TokioExecutor`).
  - Use a separate executor to isolate the work.

Subscribers should treat `notify()` as a **lightweight, non-blocking handler**.
Breaking these assumptions can stall the executor, delay messages, and cause
unbounded queue growth.

> Tip: For long-running operations, decompose the work into smaller messages
> that can be processed asynchronously.

## Memory Model

Message queues are unbounded.

This is a deliberate design decision to guarantee:

- Non-blocking publish
- Deadlock freedom
- Reentrant-safe message dispatch

As a result:

- The framework does not provide back-pressure.
- It is not suitable for high-throughput streaming workloads.
- It is intended for coordination-style messaging.

---

## Relationship to Actor Systems

Each executor behaves similarly to a single-threaded actor runtime:

- Subscribers are actor-like entities.
- Each executor acts as an actor scheduler.
- Messages are immutable (`Send + Sync`) and shared via `Arc`.
- Mailboxes are unbounded.

Unlike traditional actor systems:

- Multiple subscribers may share a single executor.
- Subscribers share a thread and are scheduled sequentially, but the framework
  does not enforce strict actor-style state isolation. Modules may share state
if desired.
- There is no enforced isolation between subscriberss
- The Router enables cross-executor message routing without requiring explicit
  actor addresses.

---

## When to Use This Framework

This framework is well-suited for:

- Agent systems
- UI-style event coordination
- Control-plane messaging
- Modular applications
- Loosely coupled component orchestration

It is not suitable for:

- High-volume streaming pipelines
- Back-pressure-sensitive workloads
- Hard real-time systems
- Memory-bounded data processing systems

---

## Design Philosophy

The framework prioritizes:

- Liveness over bounded memory
- Deterministic execution over parallel dispatch
- Simplicity over complex scheduling
- Explicit threading over implicit runtime magic

In particular:

> Progress guarantees are considered more important than memory bounds in
> coordination-style systems.
