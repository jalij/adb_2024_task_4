# Homework 4 – Implementation and Test Report

## Overview

This project implements and evaluates four transaction-locking and deadlock-handling approaches for the database homework.

The implementation uses a table containing 5,000,000 tuples. The experiments were run using Oracle OpenJDK 23 and IntelliJ IDEA Community Edition.

The four tasks are:

1. Testing different isolation levels.
2. Timestamp-based deadlock prevention.
3. Atomic lock acquisition.
4. Deadlock detection using a wait-for graph.

---

## Task 1 – Isolation Levels and Locking

### Isolation-level experiments

The four implemented isolation levels were tested with one writer performing 100 queries while a reader was running.

| Isolation level | Reader executions | Average reader time | Dirty reads | Non-repeatable reads | Result |
|---|---:|---:|---:|---:|---|
| READ_UNCOMMITTED | 37 | 51 ms | 3,599 | 48 | Writer committed |
| READ_COMMITTED | 1 | 169,359 ms | 0 | 12 | Writer committed |
| REPEATABLE_READ | Reader aborted | — | — | — | Writer committed |
| SERIAL | 2 | 915 ms | 0 | 0 | Writer committed |

The experiments demonstrate the differences between the isolation levels:

- **READ_UNCOMMITTED:** The reader can observe uncommitted changes. This can lead to dirty reads and non-repeatable reads.
- **READ_COMMITTED:** The reader only observes committed data, but a value can change between reads.
- **REPEATABLE_READ:** Read locks are retained to prevent values already read from changing during the transaction. This can cause blocking and deadlocks.
- **SERIAL:** Table-level locking provides the strongest isolation by preventing concurrent conflicting access.

The REPEATABLE_READ reader was aborted in the observed experiment. Therefore, the experiment did not establish a successful reader completion under that workload.

### Writer-count experiment

The following experiment was performed using REPEATABLE_READ without a reader:

| Number of writers | Writer execution time |
|---:|---:|
| 1 | 1,772 ms |
| 2 | 1,620 ms |
| 4 | 1,800 ms |
| 8 | 1,799 ms |
| 10 | 1,798 ms |

All writers committed, and no deadlocks were observed in these runs.

**Important:** Timestamp-based deadlock prevention was active during these measurements. These results therefore describe the tested implementation with prevention enabled, rather than an isolated baseline for the original locking implementation.

### Locking explanation

More restrictive isolation levels retain locks for longer and can reduce concurrency. Fine-grained tuple locks allow more concurrent access than table-level locks, but they also introduce the possibility of deadlocks when transactions acquire locks in different orders.

---

## Task 2 – Timestamp-Based Deadlock Prevention

Two timestamp-based policies were implemented.

### Older transaction wins

The older transaction is prioritized. If a younger transaction holds a lock that an older transaction needs, the younger transaction can be aborted.

### Younger transaction wins

The younger transaction is prioritized. If an older transaction holds a lock that a younger transaction needs, the older transaction can be aborted.

When a transaction is aborted:

1. Its changes are rolled back using the stored before-images.
2. Its acquired locks are released.
3. The transaction can retry, subject to the retry limit used for this task.

The two policies were tested. In the observed older-wins experiment, the younger transaction was rolled back. In the observed younger-wins experiment, both writers committed.

### Regression test

The timestamp-based implementation was tested again after the Writer changes:

- Isolation level: REPEATABLE_READ
- Writers: 2
- Queries per writer: 20
- Reader: disabled
- Atomic acquisition: disabled
- Deadlock detection: disabled

**Result:** Both writers committed on their first attempt. The program completed successfully with exit code 0.

---

## Task 3 – Atomic Lock Acquisition

Atomic lock acquisition was implemented so that a writer obtains all required locks before modifying any tuple.

The procedure is:

1. Attempt to acquire all required locks.
2. If all locks are acquired, perform the updates.
3. If any lock cannot be acquired, release the locks acquired during that attempt.
4. Wait according to the selected waiting strategy.
5. Retry the acquisition.

This avoids holding a partial set of locks while waiting for the remaining locks.

Two waiting strategies were tested:

- Fixed waiting.
- Exponential backoff.

### Performance experiments

| Queries per writer | Waiting strategy | Execution time | Maximum observed attempts |
|---:|---|---:|---:|
| 100 | Fixed | 1,833 ms | 1 |
| 100 | Exponential backoff | 1,920 ms | 1 |
| 1,000 | Fixed | 67,815 ms | 2,991 |
| 1,000 | Exponential backoff | 51,612 ms | 171 |

For the 1,000-query experiment, exponential backoff was approximately 23.9% faster than fixed waiting in the observed run.

The results show that the waiting strategy can have a significant effect when lock contention is high. The best strategy depends on the workload.

### Regression test

The atomic acquisition implementation was tested again after the Writer changes:

- Isolation level: REPEATABLE_READ
- Writers: 2
- Queries per writer: 20
- Reader: disabled
- Atomic acquisition: enabled
- Waiting strategy: fixed

**Result:** Both writers acquired all 20 locks on their first attempt and committed successfully. The program completed with exit code 0.

---

## Task 4 – Deadlock Detection Using a Wait-For Graph

A wait-for graph was implemented to detect deadlocks.

### Graph representation

- Each active transaction is represented by a node.
- A directed edge `A -> B` means transaction A is waiting for a lock held by transaction B.
- A cycle in the graph indicates a deadlock.

When a transaction cannot acquire a lock, the implementation adds a wait-for edge and checks whether the new edge creates a cycle. Cycle detection uses depth-first search.

### Graph maintenance

The graph is updated as transactions acquire and release locks:

- When a transaction acquires a lock, its outgoing waiting edges are removed.
- When a transaction finishes or aborts, its graph node and references to it are removed.
- Graph updates and cycle detection are synchronized using a graph monitor.

The graph represents active transactions and their current waiting relationships.

### Victim selection and rollback

When a cycle is detected, a victim is selected using the following policy:

1. Prefer a transaction with fewer previous victim selections.
2. If the counts are equal, use the transaction timestamps to break the tie, favoring the younger transaction.

The victim is asked to abort. Its changes are rolled back using before-images, and its locks are released. The writer can then retry its transaction.

The previous-victim counter is intended to reduce repeated victim selection. It is a heuristic and does not constitute a formal starvation-freedom guarantee.

### Controlled deadlock test

A controlled test was run in which two transactions each held a lock and then requested the lock held by the other transaction.

The test output confirmed:

- A cycle was detected.
- A victim was selected.
- The victim's rollback was verified.
- The victim tuple was restored.
- The surviving transaction committed.
- Both locks were released.

**Result:** The controlled deadlock test passed.

### Writer and reader workload test

A Task 4 workload was also run with:

- Isolation level: REPEATABLE_READ
- Writers: 10
- Queries per writer: 100
- Reader: enabled
- Deadlock detection: enabled

Seven deadlocks were detected during this run. Six writer transactions were selected as victims and successfully rolled back. Those writers retried and committed on their second attempt.

The reader was selected as a victim in one cycle and aborted. All ten writers eventually committed.

This demonstrates that writer rollback, lock release, and retry worked in the observed workload. It also shows that the reader can be selected as a deadlock victim.

### Additional Task 4 benchmarks

| Writers | Queries per writer | Reader | Writers committed | Runtime | Deadlocks observed |
|---:|---:|---|---:|---:|---:|
| 10 | 100 | No | 10/10 | 1,744 ms | 0 |
| 10 | 1,000 | No | 10/10 | 40,261 ms | 0 |
| 10 | 100 | Yes | 10/10 | 3,983 ms | 7 |
| 2 | 20 | Yes | 2/2 | 853 ms | 2 |

These are individual experimental runs. Execution times and deadlock counts can vary with thread scheduling and contention.

### Retry behavior

For Task 4, the Writer implementation retries an aborted transaction rather than stopping after the ordinary finite retry limit. This allows a transaction that loses a deadlock resolution to attempt the transaction again.

However, repeated retries do not prove starvation freedom. Under unfavorable scheduling or persistent contention, a transaction could continue retrying for a long time. The victim-selection heuristic reduces repeated victim selection but does not provide a formal guarantee that every transaction eventually commits.

---

## Final Summary

The project implements all four requested approaches:

- Different isolation levels and their effects on dirty and non-repeatable reads.
- Timestamp-based deadlock prevention with older-wins and younger-wins policies.
- Atomic lock acquisition with fixed and exponential waiting strategies.
- Wait-for graph deadlock detection, victim selection, rollback, lock release, and writer retries.

The regression tests performed after the Writer changes passed for Task 2 and Task 3. The controlled Task 4 deadlock test also passed, and the Task 4 reader/writer workload demonstrated successful writer rollback and retry.

The experiments illustrate the trade-offs between isolation, concurrency, waiting strategies, and deadlock handling. The results are empirical observations rather than formal guarantees of deadlock freedom or starvation freedom.
