# Homework 4 – Implementation and Test Report

## Overview

This project implements four database transaction-management tasks using Java, semaphores, row-level locks, transaction timestamps, atomic lock acquisition, and a waiting-for graph.

The table contains 5,000,000 tuples. The experiments were conducted using Oracle OpenJDK 23.0.2 and IntelliJ IDEA Community Edition.

---

## Task 1 – Isolation Levels

The implementation supports four isolation levels:

- `READ_UNCOMMITTED`
- `READ_COMMITTED`
- `REPEATABLE_READ`
- `SERIAL`

### Observed reader and writer results

The following results were obtained with one writer and 100 queries per writer:

| Isolation level | Reader executions | Average reader time | Observed anomalies | Writer result |
|---|---:|---:|---|---|
| READ_UNCOMMITTED | 37 | 51 ms | 3,599 uncommitted reads; 48 non-repeatable reads | Committed |
| READ_COMMITTED | 1 | 169,359 ms | 12 non-repeatable reads | Committed |
| REPEATABLE_READ | Reader aborted | — | Reader did not complete | Committed |
| SERIAL | 2 | 915 ms | No anomalies reported | Committed |

The anomalies observed under `READ_UNCOMMITTED` and `READ_COMMITTED` are permitted by those isolation levels.

The `REPEATABLE_READ` reader was aborted following a lock conflict handled by the timestamp-based prevention mechanism. Therefore, a completed reader-throughput measurement was not obtained for this run.

### Writer-count experiment

The following tests used `REPEATABLE_READ`, 100 queries per writer, and no reader:

| Number of writers | Total execution time | Successful commits | Deadlocks observed |
|---:|---:|---:|---:|
| 1 | 1,772 ms | 1/1 | 0 |
| 2 | 1,620 ms | 2/2 | 0 |
| 4 | 1,800 ms | 4/4 | 0 |
| 8 | 1,799 ms | 8/8 | 0 |
| 10 | 1,798 ms | 10/10 | 0 |

The smallest tested writer count without an observed deadlock was one writer. All tested writer counts completed successfully in these writer-only experiments. This is an experimental observation, not a guarantee for every execution schedule.

### How locking provides isolation

- **READ_UNCOMMITTED:** Reads do not wait for writers to commit, so uncommitted and changing values can be observed.
- **READ_COMMITTED:** Read locks are released after individual reads, allowing later reads to observe committed changes.
- **REPEATABLE_READ:** Read locks are retained during the transaction's repeated reads, preventing other transactions from modifying the locked tuples during that period.
- **SERIAL:** Table-level locking prevents conflicting concurrent operations and provides the strongest isolation in this implementation.

---

## Task 2 – Timestamp-Based Deadlock Prevention

Two timestamp-based policies are implemented:

1. **Older transaction priority:** A newer transaction holding a lock required by an older transaction is requested to abort.
2. **Younger transaction priority:** An older transaction holding a lock required by a younger transaction is requested to abort.

Transactions receive timestamps when created. Abort requests are communicated using atomic state, and writers check this state during execution.

Writers store before-images before modifying tuples. During rollback, modified tuples are restored and held locks are released.

### Verification

The older-wins experiment verified rollback and restoration of modified tuples. The younger-wins experiment completed with both writers committing in the observed run.

The writer implementation supports transaction retries after rollback, with a maximum of three attempts.

These experiments demonstrate the intended behavior in the tested schedules; they do not prove that every possible schedule has identical outcomes.

---

## Task 3 – Atomic Lock Acquisition

Writers can acquire all required write locks before modifying any tuples.

If a lock cannot be acquired:

1. Locks acquired during the current attempt are released.
2. The transaction waits.
3. It retries the complete lock-acquisition phase.
4. Tuple modifications begin only after all required locks have been acquired.

Two waiting strategies are implemented:

- Fixed waiting.
- Exponential backoff.

### Benchmark results

| Workload | Strategy | Runtime | Maximum attempts observed |
|---|---|---:|---:|
| 10 writers × 100 queries | Fixed | 1,833 ms | 1 |
| 10 writers × 100 queries | Exponential backoff | 1,920 ms | 1 |
| 10 writers × 1,000 queries | Fixed | 67,815 ms | 2,991 |
| 10 writers × 1,000 queries | Exponential backoff | 51,612 ms | 171 |

At the smaller workload, fixed waiting was slightly faster. Under the higher-contention workload, exponential backoff was approximately 23.9% faster than fixed waiting.

These are individual measurements rather than statistical averages.

---

## Task 4 – Deadlock Detection and Resolution

A waiting-for graph is implemented using transaction objects as nodes and directed edges.

### Graph structure

- **Nodes:** Active transactions. A node is maintained while the transaction is active and removed when it finishes or is cleaned up after an abort.
- **Edges:** An edge `A → B` means transaction A is waiting for a lock held by transaction B.
- **Direction:** Edges are directed because waiting is not necessarily mutual.
- **Cycle detection:** Depth-first search is used to find a path that closes a cycle.
- **Cycle checks:** A transaction performs cycle detection when a lock request cannot be granted and a waiting dependency is added.
- **Edge removal:** Outgoing waiting dependencies are removed when a transaction acquires the requested lock. Transaction graph entries and incoming references are removed when the transaction finishes or is aborted.

### Victim selection and rollback

When a cycle is detected, a victim is selected. The implementation uses victim history to prefer transactions that have been selected fewer times, with transaction age used as a tie-breaker.

The selected transaction receives an abort request. Its rollback restores modified tuples using before-images and releases its held locks. The transaction can then retry, subject to the retry limit.

### Controlled deadlock test

A controlled test creates two transactions that each hold a lock required by the other.

The observed test verified:

- A cycle was detected.
- One victim was selected.
- The victim's modified tuple was restored.
- The surviving transaction committed.
- Both locks were released.

The test completed successfully.

### Workload benchmarks

| Workload | Reader | Writers committed | Runtime | Deadlock detections |
|---|---|---:|---:|---:|
| 10 writers × 100 queries | Disabled | 10/10 | 1,744 ms | 0 |
| 10 writers × 1,000 queries | Disabled | 10/10 | 40,261 ms | 0 |
| 10 writers × 100 queries | Enabled | 10/10 | 3,983 ms | 7 |
| 2 writers × 20 queries | Enabled | 2/2 | 853 ms | 2 |

In the reader-enabled experiments, the graph detected reader-writer cycles. Writers that were selected as victims rolled back and retried. In some runs, the reader itself was selected as a victim and aborted.

### Starvation limitation

Victim history is used as a fairness heuristic to distribute aborts. However, it does not formally guarantee starvation freedom. Transactions also have a finite retry limit, so a transaction that repeatedly loses may eventually stop retrying.

---

## Run Configuration

The main program accepts the following arguments:

`isolationLevel writerTasks queriesPerWriter runReader atomicLockAcquisition waitingStrategy deadlockDetection`

Isolation-level values:

- `0` = READ_UNCOMMITTED
- `1` = READ_COMMITTED
- `2` = REPEATABLE_READ
- `3` = SERIAL

Examples:

Task 2:

`2 2 20 false false fixed`

Task 3:

`2 2 20 false true fixed`

Task 3 with exponential backoff:

`2 10 1000 false true backoff`

Task 4:

`2 10 1000 false false fixed true`

Task 4 controlled deadlock test:

`graph-test`

---

## Known Limitations

- Task 1 writer-count results are based on a limited set of individual runs and do not guarantee deadlock-free execution for every schedule.
- The `REPEATABLE_READ` reader was aborted in the recorded reader-enabled test, so its completed reader throughput could not be measured.
- Task 4's victim-history heuristic does not formally guarantee starvation freedom.
- In reader-enabled Task 4 benchmarks, the reader was sometimes selected as a victim, so those runs do not provide a completed reader-throughput measurement.
- Benchmark results depend on the machine, workload, and transaction scheduling.
- The measurements are individual runs, not averages over repeated trials.

## Conclusion

All four tasks have implementations and recorded experiments. The controlled Task 4 test verifies deadlock detection, victim selection, rollback, tuple restoration, and lock release. Task 3 experiments show that exponential backoff can improve performance under higher contention.

The remaining limitations, particularly reader aborts and the lack of a formal starvation-freedom guarantee, are documented above.
