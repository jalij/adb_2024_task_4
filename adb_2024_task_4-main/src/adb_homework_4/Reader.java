package adb_homework_4;

import java.util.ArrayList;
import java.util.BitSet;

public class Reader extends Transaction {

	public boolean displayErrors = false;

	final double[] repeatbale_read_checking;

	private final BitSet heldReadLocks = new BitSet();

	long start, stop, last_stop;
	int numExecutions = 0;

	ArrayList<UncommittedReads> un_commited = new ArrayList<>();
	ArrayList<NonRepeatableReads> non_repeatable = new ArrayList<>();

	final LockingTable table;

	public Reader(LockingTable t) {
		this.table = t;
		this.repeatbale_read_checking = new double[table.numTuples];
	}

	@Override
	public synchronized void readLockGranted(final int id) {
		heldReadLocks.set(id);
	}

	@Override
	public synchronized void readLockReleased(final int id) {
		heldReadLocks.clear(id);
	}

	@Override
	public synchronized boolean holdsReadLock(final int id) {
		return heldReadLocks.get(id);
	}

	@Override
	public void run() {
		start = System.currentTimeMillis();
		last_stop = start;

		try {
			while (table.tasksFinished.get() != LockingTable.numTasks) {

				if (isAbortRequested()) {
					rollback();
					System.out.println("Reader aborted and rolled back.");
					break;
				}

				boolean completed;

				if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
					table.getTableLock();

					try {
						completed = read();
					} finally {
						table.releaseTableLock();
					}

				} else if (table.isolationLevel == LockingTable.REPEATABLE_READ) {
					completed = read_repeatable();

				} else if (table.isolationLevel == LockingTable.READ_COMMITED) {
					completed = read_commited();

				} else if (table.isolationLevel == LockingTable.READ_UN_COMMITED) {
					completed = read();

				} else {
					System.err.println(
							"ISOLATION_LEVEL=" + table.isolationLevel
									+ " currently not supported."
					);
					break;
				}

				if (!completed || isAbortRequested()) {
					rollback();
					System.out.println("Reader aborted and rolled back.");
					break;
				}

				stop = System.currentTimeMillis();
				numExecutions++;

				System.out.println(
						"Reader finished query " + (numExecutions - 1)
								+ " needed " + (stop - last_stop)
								+ " avg run time is "
								+ (stop - start) / numExecutions
				);

				last_stop = stop;

				reportAnomalies();
			}

		} finally {
			// Release anything still held, even if the reader exits
			// because of an exception or an abort.
			releaseAllReadLocks();

			// This is the transaction's final cleanup, not a per-lock action.
			table.transactionFinished(this);
		}
	}

	private void reportAnomalies() {
		if (!un_commited.isEmpty()) {
			if (table.isolationLevel <= LockingTable.READ_UN_COMMITED) {
				System.out.println(
						"Found un_commited data " + un_commited.size()
								+ " [OK for this level]"
				);
			} else {
				System.err.println(
						"Found un_commited data " + un_commited.size()
				);
			}
		}

		if (!non_repeatable.isEmpty()) {
			if (table.isolationLevel < LockingTable.REPEATABLE_READ) {
				System.out.println(
						"Found non_repeatable reads "
								+ non_repeatable.size()
								+ " [OK for this level]"
				);
			} else {
				System.err.println(
						"Found non_repeatable reads "
								+ non_repeatable.size()
				);
			}
		}
	}

	boolean read_commited() {
		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			table.getReadLock(tid, this);

			if (isAbortRequested() || !holdsReadLock(tid)) {
				return false;
			}

			check_query_1(tid);
			table.releaseReadLock(tid, this);
		}

		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			table.getReadLock(tid, this);

			if (isAbortRequested() || !holdsReadLock(tid)) {
				return false;
			}

			check_query_2(tid);
			table.releaseReadLock(tid, this);
		}

		return true;
	}

	boolean read_repeatable() {
		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			table.getReadLock(tid, this);

			if (isAbortRequested() || !holdsReadLock(tid)) {
				return false;
			}

			check_query_1(tid);
		}

		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			check_query_2(tid);
			table.releaseReadLock(tid, this);
		}

		return true;
	}

	void check_query_1(final int tid) {
		double[] tuple = table.getTuple(tid);

		repeatbale_read_checking[tid] =
				tuple[LockingTable.DATA_VALUE];

		int modified_by =
				(int) tuple[LockingTable.MODIFIED_BY];

		if (modified_by != LockingTable.NOT_MODIFIED
				&& !table.myWriter[modified_by].comitted.get()) {

			if (displayErrors) {
				System.err.println(
						"Seeing non committed values of task "
								+ modified_by + " at " + tid
				);
			}

			un_commited.add(
					new UncommittedReads(numExecutions, tid, modified_by)
			);
		}
	}

	private void check_query_2(final int tid) {
		double[] tuple = table.getTuple(tid);

		double check = tuple[LockingTable.DATA_VALUE];

		if (check != repeatbale_read_checking[tid]) {
			if (displayErrors) {
				System.err.println(
						"Found non-repeatable read at " + tid
				);
			}

			non_repeatable.add(
					new NonRepeatableReads(numExecutions, tid)
			);
		}

		int modified_by =
				(int) tuple[LockingTable.MODIFIED_BY];

		if (modified_by != LockingTable.NOT_MODIFIED
				&& !table.myWriter[modified_by].comitted.get()) {

			if (displayErrors) {
				System.err.println(
						"Seeing non committed values of task "
								+ modified_by + " at " + tid
				);
			}

			un_commited.add(
					new UncommittedReads(numExecutions, tid, modified_by)
			);
		}
	}

	private boolean read() {
		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			check_query_1(tid);
		}

		for (int tid = 0; tid < table.numTuples; tid++) {
			if (isAbortRequested()) {
				return false;
			}

			check_query_2(tid);
		}

		return true;
	}

	private void releaseAllReadLocks() {
		BitSet locksToRelease;

		synchronized (this) {
			locksToRelease = (BitSet) heldReadLocks.clone();
		}

		for (int tid = locksToRelease.nextSetBit(0);
			 tid >= 0;
			 tid = locksToRelease.nextSetBit(tid + 1)) {

			table.releaseReadLock(tid, this);
		}
	}

	@Override
	public boolean rollback() {
		if (!myWriteLocks().isEmpty()) {
			System.err.println(
					"Reader should not hold write locks."
			);
		}

		releaseAllReadLocks();

		isRolledBack.set(true);
		return !hasLocks();
	}

	class UncommittedReads {
		final int num_executions, tid, modified_by;

		public UncommittedReads(
				int num_executions,
				int tid,
				int modified_by) {
			this.tid = tid;
			this.num_executions = num_executions;
			this.modified_by = modified_by;
		}

		@Override
		public String toString() {
			return "Seeing non committed values of task "
					+ modified_by + " at " + tid;
		}
	}

	class NonRepeatableReads {
		final int num_executions, tid;

		public NonRepeatableReads(int num_executions, int tid) {
			this.tid = tid;
			this.num_executions = num_executions;
		}

		@Override
		public String toString() {
			return "Found non-repeatable read at " + tid;
		}
	}
}