package adb_homework_4;

import java.util.BitSet;

public class Reader extends Transaction implements Runnable {

	private final LockingTable table;

	private final BitSet heldReadLocks = new BitSet();

	private int numQueries = 0;
	private int numUncommittedReads = 0;
	private int numNonRepeatableReads = 0;

	private double[][] firstRead;
	private double[][] secondRead;

	private long startTime;
	private long stopTime;

	public Reader(LockingTable table) {
		this.table = table;
		this.firstRead = new double[table.numTuples][3];
		this.secondRead = new double[table.numTuples][3];
	}

	@Override
	public synchronized void readLockGranted(int id) {
		heldReadLocks.set(id);
		super.readLockGranted(id);
	}

	@Override
	public synchronized void readLockReleased(int id) {
		heldReadLocks.clear(id);
		super.readLockReleased(id);
	}

	@Override
	public synchronized boolean holdsReadLock(int id) {
		return heldReadLocks.get(id);
	}

	@Override
	public synchronized boolean hasLocks() {
		return !heldReadLocks.isEmpty() || super.hasLocks();
	}

	@Override
	public void run() {

		startTime = System.currentTimeMillis();

		try {
			begin_of_transaction();

			while (table.tasksFinished.get() != LockingTable.numTasks
					&& !isAbortRequested()) {

				if (table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
					readWithTableLock();

				} else if (table.isolationLevel
						== LockingTable.REPEATABLE_READ) {
					readRepeatable();

				} else if (table.isolationLevel
						== LockingTable.READ_COMMITED) {
					readCommitted();

				} else {
					readUncommitted();
				}

				if (isAbortRequested()) {
					rollback();
					break;
				}

				numQueries++;

				if (table.tasksFinished.get() == LockingTable.numTasks) {
					break;
				}
			}

			if (!isRolledBack()) {
				releaseAllReadLocks();
			}

		} finally {
			// Remove the reader from the Task 4 waiting-for graph.
			table.transactionFinished(this);

			stopTime = System.currentTimeMillis();

			printResults();
		}
	}

	private void readWithTableLock() {

		table.getTableLock();

		try {
			for (int i = 0; i < table.numTuples; i++) {
				firstRead[i] = table.getTuple(i).clone();
			}

			for (int i = 0; i < table.numTuples; i++) {
				secondRead[i] = table.getTuple(i).clone();
			}

			checkQuery1();
			checkQuery2();

		} finally {
			table.releaseTableLock();
		}
	}

	private void readRepeatable() {

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			table.getReadLock(i, this);

			if (isAbortRequested()) {
				return;
			}

			firstRead[i] = table.getTuple(i).clone();
		}

		checkQuery1();

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			secondRead[i] = table.getTuple(i).clone();
		}

		checkQuery2();

		releaseAllReadLocks();
	}

	private void readCommitted() {

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			table.getReadLock(i, this);

			if (isAbortRequested()) {
				return;
			}

			firstRead[i] = table.getTuple(i).clone();

			table.releaseReadLock(i, this);
		}

		checkQuery1();

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			table.getReadLock(i, this);

			if (isAbortRequested()) {
				return;
			}

			secondRead[i] = table.getTuple(i).clone();

			table.releaseReadLock(i, this);
		}

		checkQuery2();
	}

	private void readUncommitted() {

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			firstRead[i] = table.getTuple(i).clone();
		}

		checkQuery1();

		for (int i = 0; i < table.numTuples; i++) {

			if (isAbortRequested()) {
				return;
			}

			secondRead[i] = table.getTuple(i).clone();
		}

		checkQuery2();
	}

	private void checkQuery1() {

		for (int i = 0; i < table.numTuples; i++) {

			int modifiedBy =
					(int) firstRead[i][LockingTable.MODIFIED_BY];

			if (modifiedBy != LockingTable.NOT_MODIFIED
					&& modifiedBy >= 0
					&& modifiedBy < table.myWriter.length) {

				if (!table.myWriter[modifiedBy].isCommitted()) {
					numUncommittedReads++;
				}
			}
		}
	}

	private void checkQuery2() {

		for (int i = 0; i < table.numTuples; i++) {

			int modifiedBy =
					(int) secondRead[i][LockingTable.MODIFIED_BY];

			if (modifiedBy != LockingTable.NOT_MODIFIED
					&& modifiedBy >= 0
					&& modifiedBy < table.myWriter.length) {

				if (!table.myWriter[modifiedBy].isCommitted()) {
					numUncommittedReads++;
				}
			}

			if (firstRead[i][LockingTable.DATA_VALUE]
					!= secondRead[i][LockingTable.DATA_VALUE]) {

				numNonRepeatableReads++;
			}
		}
	}

	private synchronized void releaseAllReadLocks() {

		for (int i = heldReadLocks.nextSetBit(0);
			 i >= 0;
			 i = heldReadLocks.nextSetBit(i + 1)) {

			table.releaseReadLock(i, this);
		}
	}

	@Override
	public synchronized boolean rollback() {

		if (isRolledBack()) {
			return true;
		}

		releaseAllReadLocks();

		isRolledBack.set(true);

		return !hasLocks();
	}

	private void printResults() {

		System.out.println();
		System.out.println("========== READER RESULTS ==========");

		System.out.println("Reader full executions: " + numQueries);

		System.out.println("Uncommitted reads: "
				+ numUncommittedReads);

		System.out.println("Non-repeatable reads: "
				+ numNonRepeatableReads);

		System.out.println("Reader runtime: "
				+ (stopTime - startTime) + " ms");

		System.out.println("Reader locks released: "
				+ !hasLocks());

		System.out.println("====================================");
	}
}