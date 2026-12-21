# Homework 4 – implementation notes
# Homework 4 – Implementation and Test Report

## Task 1 – Isolation Levels

The implementation supports four isolation levels:

- READ_UN_COMMITTED
- READ_COMMITTED
- REPEATABLE_READ
- SERIAL


The observed results included dirty and non-repeatable reads under READ_UN_COMMITTED, and non-repeatable reads under READ_COMMITTED. REPEATABLE_READ and SERIAL provided stronger protection.

Performance results and experimental limitations are documented in the accompanying presentation.

**Note:** The exact minimum writer-task count without observed deadlocks has not yet been established.

## Task 2 – Timestamp-Based Deadlock Prevention

Two timestamp-based policies are implemented:

1. Older transaction priority: newer conflicting transactions are requested to abort.
2. Younger transaction priority: older conflicting transactions are requested to abort.

Transactions maintain timestamps and an abort-request flag. Writers store before-images so that rollback can restore modified tuples. Rollback also releases held locks.

Rollback was tested, including verification of restored tuple values and released locks.

## Task 3 – Atomic Lock Acquisition

Writers can acquire all required write locks before modifying tuples.

If a lock cannot be acquired, the writer releases the locks acquired during that attempt, waits, and retries.

Two waiting strategies are supported:

- Fixed waiting.
- Exponential backoff.

Experiments compared both strategies at different query counts. Under higher contention, exponential backoff performed better in the recorded tests.

## Task 4 – Deadlock Detection and Resolution

A waiting-for graph is implemented.

- Nodes represent active transactions.
- A directed edge A → B means transaction A is waiting for a lock held by transaction B.
- Cycle detection uses depth-first search.
- When a cycle is detected, a victim is selected.
- The victim receives an abort request, rolls back its changes, and releases its locks.
- Graph entries are removed when transactions acquire locks or finish.

A controlled deadlock test verified cycle detection, victim selection, rollback, tuple restoration, and lock release.

Victim history is used to distribute victim selection. This is a fairness heuristic and does not guarantee freedom from starvation.

## Experimental Results

Recorded benchmark results include:

- Task 2 rollback verification.
- Task 3 fixed-wait versus exponential-backoff comparisons.
- Task 4 waiting-graph benchmarks.
- A controlled Task 4 deadlock test.

The measured results and their limitations are presented in the accompanying Homework 4 presentation.

## Run Configuration

The main program accepts:

`isolationLevel writerTasks queriesPerWriter runReader atomicLockAcquisition waitingStrategy deadlockDetection`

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

Isolation levels:

- 0 = READ_UN_COMMITTED
- 1 = READ_COMMITTED
- 2 = REPEATABLE_READ
- 3 = SERIAL

## Known Limitations

The smallest writer-task count without observed deadlocks for Task 1 has not yet been determined experimentally.

The Task 4 victim-history heuristic does not provide a formal starvation-freedom guarantee.

Benchmark measurements are machine- and workload-dependent.
