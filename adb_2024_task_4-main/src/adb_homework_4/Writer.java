
package adb_homework_4;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class Writer extends Transaction {

	private static final int MAX_TRANSACTION_ATTEMPTS = 3;

	final int task;
	final int[] ids_to_update;

	public final AtomicBoolean comitted = new AtomicBoolean(false);

	final LockingTable table;

	private final double[][] beforeImages;
	private final boolean[] modified;

	private long atomicAttempts = 0;

	public Writer(int id, LockingTable t) {
		task = id;
		table = t;

		ids_to_update = new int[LockingTable.numQueriesPerTask];
		beforeImages = new double[LockingTable.numQueriesPerTask][];
		modified = new boolean[LockingTable.numQueriesPerTask];

		getTuplesForUpdate();
	}

	private void getTuplesForUpdate() {
		for (int q = 0; q < ids_to_update.length; q++) {
			int id;

			do {
				id = table.rand.nextInt(table.numTuples);
			} while (contains(id, q));

			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int limit) {
		for (int i = 0; i < limit; i++) {
			if (ids_to_update[i] == id) {
				return true;
			}
		}
		return false;
	}

	@Override
	public void run() {
		long writerStart = System.currentTimeMillis();
		boolean committed = false;

		try {
			for (int attempt = 1;
				 attempt <= MAX_TRANSACTION_ATTEMPTS;
				 attempt++) {

				resetAttemptState();

				// Never execute an attempt unless it started successfully.
				if (!begin_of_transaction()) {
					System.err.println(
							"Task " + task
									+ " could not start attempt " + attempt
									+ " because locks are still held."
					);
					break;
				}

				System.out.println(
						"Task " + task + " starting transaction attempt "
								+ attempt + "/" + MAX_TRANSACTION_ATTEMPTS
				);

				boolean completed = executeTransaction();

				// Commit and abort are arbitrated atomically by Transaction.
				if (completed && tryCommit()) {
					comitted.set(true);
					committed = true;

					releaseAllLocks();

					System.out.println(
							"Task " + task
									+ " committed on attempt " + attempt
					);
					break;
				}

				// An incomplete or aborted attempt must be rolled back.
				boolean rollbackSuccessful = rollback();

				if (!rollbackSuccessful) {
					System.err.println(
							"Task " + task
									+ " rollback failed. Retrying is unsafe."
					);
					break;
				}

				if (attempt < MAX_TRANSACTION_ATTEMPTS) {
					System.out.println(
							"Task " + task
									+ " will retry after verified rollback."
					);
				}
			}

			if (!committed) {
				System.out.println(
						"Task " + task
								+ " could not commit after "
								+ MAX_TRANSACTION_ATTEMPTS
								+ " attempts."
				);
			}

		} finally {
			// Remove this transaction from any waiting-for graph entries.
			table.transactionFinished(this);

			long elapsed = System.currentTimeMillis() - writerStart;

			System.out.println(
					"Done task " + task
							+ " in " + elapsed
							+ " ms. I am finisher number "
							+ table.tasksFinished.incrementAndGet()
							+ (committed
							? " (committed)"
							: " (aborted after retries)")
							+ (LockingTable.atomicLockAcquisition
							? " [atomic attempts=" + atomicAttempts + "]"
							: "")
			);
		}
	}

	private void resetAttemptState() {
		Arrays.fill(beforeImages, null);
		Arrays.fill(modified, false);

		comitted.set(false);
		atomicAttempts = 0;
	}

	private boolean executeTransaction() {

		if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
			table.getTableLock();

			try {
				updateWithoutRowLocks();
			} finally {
				table.releaseTableLock();
			}

			return !isAbortRequested();
		}

		if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
			if (LockingTable.atomicLockAcquisition) {
				return updateAtomic();
			}

			return updateRepeatableRead();
		}

		if (table.isolationLevel == LockingTable.READ_COMMITED) {
			return updateReadCommitted();
		}

		if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
			updateWithoutRowLocks();
			return !isAbortRequested();
		}

		System.err.println(
				"ISOLATION_LEVEL=" + table.isolationLevel + " unsupported."
		);

		return false;
	}

	/**
	 * Task 3: acquire every write lock before changing any tuple.
	 */
	private boolean updateAtomic() {
		long waitMillis = LockingTable.INITIAL_WAIT_MILLIS;

		while (!isAbortRequested()) {
			atomicAttempts++;
			boolean allAcquired = true;

			for (int tid : ids_to_update) {
				if (isAbortRequested()
						|| !table.tryAcquireAtomicWriteLock(tid, this)) {
					allAcquired = false;
					break;
				}
			}

			if (allAcquired) {
				System.out.println(
						"Task " + task + " acquired all "
								+ ids_to_update.length
								+ " locks after " + atomicAttempts
								+ " attempt(s)."
				);
				break;
			}

			// Do not retain a partial set of locks while waiting.
			releaseAllWriteLocks();

			if (isAbortRequested()) {
				return false;
			}

			try {
				Thread.sleep(waitMillis);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				requestAbort();
				return false;
			}

			if ("backoff".equalsIgnoreCase(
					LockingTable.waitingStrategy)) {
				waitMillis = Math.min(
						LockingTable.MAX_WAIT_MILLIS,
						waitMillis * 2
				);
			} else {
				waitMillis = LockingTable.INITIAL_WAIT_MILLIS;
			}
		}

		if (isAbortRequested()) {
			return false;
		}

		// All locks are held before the first tuple is modified.
		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				return false;
			}

			int tid = ids_to_update[position];
			double newValue = table.rand.nextDouble() * table.maxValue;

			beforeImages[position] = table.update(tid, task, newValue);
			modified[position] = true;
		}

		return !isAbortRequested();
	}

	private boolean updateRepeatableRead() {
		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				return false;
			}

			int tid = ids_to_update[position];

			table.getWriteLock(tid, this);

			if (isAbortRequested() || !holdsWriteLock(tid)) {
				return false;
			}

			double newValue = table.rand.nextDouble() * table.maxValue;

			beforeImages[position] = table.update(tid, task, newValue);
			modified[position] = true;
		}

		return !isAbortRequested();
	}

	/**
	 * Retain write locks until commit so rollback can safely restore
	 * every tuple modified by this transaction.
	 */
	private boolean updateReadCommitted() {
		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				return false;
			}

			int tid = ids_to_update[position];

			table.getWriteLock(tid, this);

			if (isAbortRequested() || !holdsWriteLock(tid)) {
				return false;
			}

			double newValue = table.rand.nextDouble() * table.maxValue;

			beforeImages[position] = table.update(tid, task, newValue);
			modified[position] = true;
		}

		return !isAbortRequested();
	}

	private void updateWithoutRowLocks() {
		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				return;
			}

			int tid = ids_to_update[position];
			double newValue = table.rand.nextDouble() * table.maxValue;

			beforeImages[position] = table.update(tid, task, newValue);
			modified[position] = true;
		}
	}

	private void releaseAllWriteLocks() {
		for (int tid : myWriteLocks()) {
			table.releaseWriteLock(tid);
		}
	}

	private void releaseAllLocks() {
		releaseAllWriteLocks();

		for (int tid : myReadLocks()) {
			table.releaseReadLock(tid, this);
		}
	}

	@Override
	public synchronized boolean rollback() {

		if (isRolledBack()) {
			return true;
		}

		boolean allRestored = true;
		int restored = 0;
		int modifiedCount = 0;

		// Restore in reverse modification order, while locks are held.
		for (int position = ids_to_update.length - 1;
			 position >= 0;
			 position--) {

			if (!modified[position] || beforeImages[position] == null) {
				continue;
			}

			modifiedCount++;

			int tid = ids_to_update[position];

			if (!holdsWriteLock(tid)) {
				allRestored = false;
				continue;
			}

			table.restoreOldTupleValues(beforeImages[position], tid);

			if (Arrays.equals(
					table.getTuple(tid),
					beforeImages[position])) {
				restored++;
			} else {
				allRestored = false;
			}
		}

		// Release locks only after restoration is complete.
		releaseAllLocks();

		comitted.set(false);
		isRolledBack.set(true);

		boolean noLocksRemain = !hasLocks();

		boolean success = allRestored
				&& noLocksRemain
				&& restored == modifiedCount;

		System.out.println(
				"Task " + task
						+ (success
						? " ROLLBACK VERIFIED: "
						: " ROLLBACK CHECK FAILED: ")
						+ "restored " + restored
						+ " of " + modifiedCount
						+ " modified tuples; all locks released="
						+ noLocksRemain + "."
		);

		return success;
	}

	@Override
	public String toString() {
		return "Task " + task + " updating "
				+ (ids_to_update.length < 10
				? Arrays.toString(ids_to_update)
				: "[" + ids_to_update[0] + ", "
				+ ids_to_update[1] + ", "
				+ ids_to_update[2] + ", ...]");
	}
}
