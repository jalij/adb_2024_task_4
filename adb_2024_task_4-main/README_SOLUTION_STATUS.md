# Homework 4 – implementation notes

## Current source fixes

This version includes foundational corrections to the supplied starter project:

- Transaction lock bookkeeping now represents locks currently held. Reader lock releases remove their IDs from the transaction's tracking list, preventing the repeatable-read reader from accumulating millions of stale lock IDs.
- The executor now reserves one additional worker when the reader is enabled. This prevents the reader from occupying the only worker when testing a single writer.
- Writers retain the before-images returned by `LockingTable.update`, which is required for rollback.
- Writer rollback releases locks in reverse acquisition order and updates the lock bookkeeping.
- `main` accepts experiment parameters, so isolation level, writer count, query count, and reader enablement can be varied without editing source.

## Run configuration

`LockingTable` accepts these command-line arguments:

`isolationLevel writerTasks queriesPerWriter runReader`

Isolation levels: `0=READ_UN_COMMITED`, `1=READ_COMMITED`, `2=REPEATABLE_READ`, `3=SERIAL`.

Example: `2 2 100 true` runs repeatable read with two writer tasks, 100 updates per writer, and the reader enabled.

## Important scope note

The timestamp-based deadlock prevention variants (Task 2), atomic all-lock acquisition (Task 3), and wait-for-graph victim detection (Task 4) are not yet implemented in this source package. The current changes repair the starter-code foundations and make Task 1 experiments easier to run; they must not be submitted as a completed four-task solution. Benchmark values must be collected by running the program on the target machine.
