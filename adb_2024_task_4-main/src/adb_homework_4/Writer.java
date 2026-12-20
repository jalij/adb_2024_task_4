
package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class Writer extends Transaction {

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

		ids_to_update =
				new int[LockingTable.numQueriesPerTask];

		beforeImages =
				new double[LockingTable.numQueriesPerTask][];

		modified =
				new boolean[LockingTable.numQueriesPerTask];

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

		try {

			begin_of_transaction();

			if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {

				table.getTableLock();

				try {
					updateWithoutRowLocks();
				} finally {
					table.releaseTableLock();
				}

			} else if (table.isolationLevel ==
					LockingTable.REPEATABLE_READ) {

				if (LockingTable.atomicLockAcquisition) {
					updateAtomic();
				} else {
					updateRepeatableRead();
				}

			} else if (table.isolationLevel ==
					LockingTable.READ_COMMITED) {

				updateReadCommitted();

			} else if (table.isolationLevel ==
					LockingTable.READ_UN_COMMITED) {

				updateWithoutRowLocks();

			} else {

				System.err.println(
						"ISOLATION_LEVEL=" + table.isolationLevel
								+ " unsupported.");

				return;
			}

			if (isAbortRequested() && !isRolledBack()) {
				rollback();
			}

			if (!isRolledBack()) {
				comitted.set(true);
				releaseAllWriteLocks();
			}

		} finally {

			// Remove this transaction's remaining graph edges.
			table.transactionFinished(this);

			long elapsed =
					System.currentTimeMillis() - writerStart;

			System.out.println(
					"Done task " + task + " in " + elapsed
							+ " ms. I am finisher number "
							+ table.tasksFinished.incrementAndGet()
							+ (isRolledBack()
							? " (aborted and rolled back)"
							: " (committed)")
							+ (LockingTable.atomicLockAcquisition
							? " [atomic attempts=" + atomicAttempts + "]"
							: ""));
		}
	}

	// --------------------------------------------------
	// TASK 3: ATOMIC LOCK ACQUISITION
	// --------------------------------------------------

	private void updateAtomic() {

		long waitMillis =
				LockingTable.INITIAL_WAIT_MILLIS;

		while (!isAbortRequested()) {

			atomicAttempts++;

			boolean allAcquired = true;

			for (int tid : ids_to_update) {

				if (isAbortRequested() ||
						!table.tryAcquireAtomicWriteLock(tid, this)) {

					allAcquired = false;
					break;
				}
			}

			if (allAcquired) {

				System.out.println(
						"Task " + task
								+ " acquired all " + ids_to_update.length
								+ " locks after " + atomicAttempts
								+ " attempt(s).");

				break;
			}

			releaseAllWriteLocks();

			if (isAbortRequested()) {
				rollback();
				return;
			}

			try {
				Thread.sleep(waitMillis);

			} catch (InterruptedException e) {

				Thread.currentThread().interrupt();
				requestAbort();
				rollback();
				return;
			}

			if (LockingTable.waitingStrategy.equals("backoff")) {

				waitMillis = Math.min(
						LockingTable.MAX_WAIT_MILLIS,
						waitMillis * 2);

			} else {

				waitMillis =
						LockingTable.INITIAL_WAIT_MILLIS;
			}
		}

		if (isAbortRequested()) {
			rollback();
			return;
		}

		// Modify tuples only after acquiring every required lock.
		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				rollback();
				return;
			}

			int tid = ids_to_update[position];

			double newValue =
					table.rand.nextDouble() * table.maxValue;

			beforeImages[position] =
					table.update(tid, task, newValue);

			modified[position] = true;
		}

		if (isAbortRequested()) {
			rollback();
			return;
		}

		comitted.set(true);
		releaseAllWriteLocks();
	}

	// --------------------------------------------------
	// TASK 2 AND TASK 4: REPEATABLE READ
	// --------------------------------------------------

	private void updateRepeatableRead() {

		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				rollback();
				return;
			}

			int tid = ids_to_update[position];

			table.getWriteLock(tid, this);

			if (isAbortRequested() ||
					!myWriteLocks.contains(tid)) {

				rollback();
				return;
			}

			double newValue =
					table.rand.nextDouble() * table.maxValue;

			beforeImages[position] =
					table.update(tid, task, newValue);

			modified[position] = true;
		}

		if (isAbortRequested()) {
			rollback();
			return;
		}

		comitted.set(true);
		releaseAllWriteLocks();
	}

	private void updateReadCommitted() {

		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				rollback();
				return;
			}

			int tid = ids_to_update[position];

			table.getWriteLock(tid, this);

			if (isAbortRequested() ||
					!myWriteLocks.contains(tid)) {

				rollback();
				return;
			}

			double newValue =
					table.rand.nextDouble() * table.maxValue;

			beforeImages[position] =
					table.update(tid, task, newValue);

			modified[position] = true;

			table.releaseWriteLock(tid);
		}

		if (isAbortRequested()) {
			rollback();
			return;
		}

		comitted.set(true);
	}

	private void updateWithoutRowLocks() {

		for (int position = 0;
			 position < ids_to_update.length;
			 position++) {

			if (isAbortRequested()) {
				rollback();
				return;
			}

			int tid = ids_to_update[position];

			double newValue =
					table.rand.nextDouble() * table.maxValue;

			beforeImages[position] =
					table.update(tid, task, newValue);

			modified[position] = true;
		}

		if (isAbortRequested()) {
			rollback();
			return;
		}

		comitted.set(true);
	}

	private void releaseAllWriteLocks() {

		ArrayList<Integer> locks =
				new ArrayList<>(myWriteLocks);

		for (int tid : locks) {
			table.releaseWriteLock(tid);
		}
	}

	// --------------------------------------------------
	// ROLLBACK
	// --------------------------------------------------

	@Override
	public synchronized boolean rollback() {

		if (isRolledBack()) {
			return true;
		}

		boolean allRestored = true;

		int restored = 0;
		int modifiedCount = 0;

		// Restore modified tuples in reverse order.
		for (int position = ids_to_update.length - 1;
			 position >= 0;
			 position--) {

			if (!modified[position] ||
					beforeImages[position] == null) {
				continue;
			}

			modifiedCount++;

			int tid = ids_to_update[position];

			if (!myWriteLocks.contains(tid)) {
				allRestored = false;
				continue;
			}

			table.restoreOldTupleValues(
					beforeImages[position],
					tid);

			if (Arrays.equals(
					table.getTuple(tid),
					beforeImages[position])) {

				restored++;

			} else {

				allRestored = false;
			}
		}

		// Release write locks only after restoration.
		releaseAllWriteLocks();

		ArrayList<Integer> readLocks =
				new ArrayList<>(myReadLocks);

		for (int tid : readLocks) {
			table.releaseReadLock(tid, this);
		}

		boolean noLocksRemain =
				myWriteLocks.isEmpty() &&
						myReadLocks.isEmpty();

		comitted.set(false);
		isRolledBack.set(true);

		boolean success =
				allRestored &&
						noLocksRemain &&
						restored == modifiedCount;

		System.out.println(
				"Task " + task
						+ (success
						? " ROLLBACK VERIFIED: "
						: " ROLLBACK CHECK FAILED: ")
						+ "restored " + restored
						+ " of " + modifiedCount
						+ " modified tuples; all locks released="
						+ noLocksRemain + ".");

		return success;
	}

	@Override
	public String toString() {

		return "Task " + task + " updating "
				+ (ids_to_update.length < 10
				? Arrays.toString(ids_to_update)
				: "[" + ids_to_update[0]
				+ ", " + ids_to_update[1]
				+ ", " + ids_to_update[2]
				+ ", ...]");
	}
}
