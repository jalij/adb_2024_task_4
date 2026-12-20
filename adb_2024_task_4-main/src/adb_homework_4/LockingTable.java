package adb_homework_4;

import java.util.*;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class LockingTable {

	static int numTasks = 10;
	static int numQueriesPerTask = 100;

	final Writer[] myWriter;

	static final int THOUSAND = 1000;
	static final long ADDITIONAL_WRITE_COST = 10;

	Random rand = new Random(123456);

	int numTuples = 5 * THOUSAND * THOUSAND;
	double maxValue = 50.0;

	AtomicInteger tasksFinished;

	public static final int NOT_MODIFIED = -1;

	boolean runReader = true;
	boolean runWriter = true;

	private double[][] tableData;

	static final int DATA_ID = 0;
	static final int DATA_VALUE = 1;
	static final int MODIFIED_BY = 2;

	static final int READ_UN_COMMITED = 0;
	static final int READ_COMMITED = 1;
	static final int REPEATABLE_READ = 2;
	static final int USE_TABLE_LOCKS = 3;

	static final int OLDER_WINS = 0;
	static final int YOUNGER_WINS = 1;
	static int timestampPolicy = YOUNGER_WINS;

	static boolean atomicLockAcquisition = false;
	static String waitingStrategy = "fixed";
	static final long INITIAL_WAIT_MILLIS = 10;
	static final long MAX_WAIT_MILLIS = 200;

	// TASK 4
	static boolean deadlockDetection = false;

	private final Object graphMonitor = new Object();

	// Edge A -> B means transaction A waits for transaction B.
	private final Map<Transaction, Set<Transaction>> waitingGraph =
			new IdentityHashMap<>();

	// Tracks previous victim selections to distribute aborts.
	private final Map<Transaction, Integer> victimHistory =
			new IdentityHashMap<>();

	final int isolationLevel;

	static final String[] LOCK_LEVEL_NAMES = {
			"READ_UN_COMMITED",
			"READ_COMMITED",
			"REPEATABLE_READ",
			"SERIAL"
	};

	private final Semaphore[] rowLocks;
	private final Semaphore table_lock = new Semaphore(1, true);

	private final ConcurrentMap<Integer, Transaction> writeLockOwners =
			new ConcurrentHashMap<>();

	private volatile Reader activeReader;

	private static final long LOCK_WAIT_MILLIS = 100;
	private static final long TIME_OUT = 5;

	public LockingTable(final int isolation_level) {

		if (isolation_level < 0 ||
				isolation_level >= LOCK_LEVEL_NAMES.length) {
			throw new IllegalArgumentException(
					"Invalid isolation level: " + isolation_level);
		}

		this.isolationLevel = isolation_level;
		this.tasksFinished = new AtomicInteger(0);
		this.myWriter = new Writer[numTasks];

		System.out.println("Creating Table with isolation level "
				+ LOCK_LEVEL_NAMES[isolation_level]
				+ " with " + numTuples + " tuples");

		this.tableData = new double[numTuples][3];
		this.rowLocks = new Semaphore[numTuples];

		System.out.print("Creating DB ");

		for (int i = 0; i < numTuples; i++) {
			tableData[i][DATA_ID] = i;
			tableData[i][DATA_VALUE] = rand.nextDouble() * maxValue;
			tableData[i][MODIFIED_BY] = NOT_MODIFIED;
			rowLocks[i] = new Semaphore(numTasks, true);
		}

		System.out.println("[DONE]");
	}

	void registerReader(Reader reader) {
		activeReader = reader;
	}

	void startWriters(ThreadPoolExecutor executor) {

		for (int i = 0; i < numTasks; i++) {
			myWriter[i] = new Writer(i, this);
		}

		for (Writer writer : myWriter) {
			System.out.println("Starting " + writer);
			executor.execute(writer);
		}

		executor.shutdown();
	}

	public void run() {

		if (!runReader) {
			System.out.println("Not running reader");
		}

		if (!runWriter) {
			System.out.println("Not running writers");
		}

		int threadCount = numTasks + (runReader ? 1 : 0);

		ThreadPoolExecutor executor =
				(ThreadPoolExecutor) Executors.newFixedThreadPool(
						Math.max(1, threadCount));

		if (runReader) {
			Reader reader = new Reader(this);
			registerReader(reader);
			executor.execute(reader);
		}

		if (runWriter) {
			startWriters(executor);
		} else {
			executor.shutdown();
		}

		long start = System.currentTimeMillis();

		while (!executor.isTerminated()) {
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				break;
			}
		}

		long stop = System.currentTimeMillis();

		System.out.println("[DONE] Task execution after roughly "
				+ (stop - start) + " ms finished: "
				+ tasksFinished.get() + " of " + numTasks);
	}

	public static void main(String[] args) {

		// Special Task 4 test mode.
		if (args.length > 0 &&
				args[0].equalsIgnoreCase("graph-test")) {

			numTasks = 2;
			deadlockDetection = true;

			LockingTable testTable =
					new LockingTable(REPEATABLE_READ);

			testTable.runControlledDeadlockTest();
			return;
		}

		// Args:
		// 0 isolation
		// 1 writer tasks
		// 2 queries per writer
		// 3 run reader
		// 4 Task 3 atomic mode
		// 5 waiting strategy
		// 6 Task 4 graph mode

		int isolationLevel =
				args.length > 0
						? Integer.parseInt(args[0])
						: REPEATABLE_READ;

		numTasks =
				args.length > 1
						? Integer.parseInt(args[1])
						: 2;

		numQueriesPerTask =
				args.length > 2
						? Integer.parseInt(args[2])
						: 100;

		atomicLockAcquisition =
				args.length > 4 &&
						Boolean.parseBoolean(args[4]);

		waitingStrategy =
				args.length > 5
						? args[5].toLowerCase()
						: "fixed";

		deadlockDetection =
				args.length > 6 &&
						Boolean.parseBoolean(args[6]);

		// Task 4 uses ordinary incremental locking, not Task 3 atomic mode.
		if (deadlockDetection) {
			atomicLockAcquisition = false;
		}

		if (!waitingStrategy.equals("fixed") &&
				!waitingStrategy.equals("backoff")) {
			throw new IllegalArgumentException(
					"Waiting strategy must be fixed or backoff");
		}

		LockingTable table = new LockingTable(isolationLevel);

		table.runReader =
				args.length <= 3 ||
						Boolean.parseBoolean(args[3]);

		System.out.println("Locking strategy: "
				+ (deadlockDetection
				? "TASK 4 WAITING-FOR GRAPH"
				: atomicLockAcquisition
				? "TASK 3 ATOMIC (" + waitingStrategy + ")"
				: "TASK 2 TIMESTAMP"));

		table.run();
	}

	public double[] getTuple(final int tid) {
		return tableData[tid];
	}

	public double[] update(
			final int tid,
			final int task,
			final double new_value) {

		double[] tuple = tableData[tid];
		double[] beforeImage = new double[tuple.length];

		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);

		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE] = new_value;

		try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}

		return beforeImage;
	}

	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		System.arraycopy(
				beforeImage, 0,
				tableData[tid], 0,
				tableData[tid].length);
	}

	public void getTableLock() {
		table_lock.acquireUninterruptibly();
	}

	public void releaseTableLock() {
		table_lock.release();
	}

	private boolean shouldAbort(
			Transaction requester,
			Transaction holder) {

		if (requester == holder) {
			return false;
		}

		if (timestampPolicy == OLDER_WINS) {
			return holder.timestamp > requester.timestamp;
		}

		if (timestampPolicy == YOUNGER_WINS) {
			return holder.timestamp < requester.timestamp;
		}

		return false;
	}

	private void handleConflict(
			Transaction requester,
			Transaction holder) {

		if (holder != null &&
				holder != requester &&
				shouldAbort(requester, holder)) {
			holder.requestAbort();
		}
	}

	// --------------------------------------------------
	// TASK 4: WAITING-FOR GRAPH
	// --------------------------------------------------

	private boolean addWaitEdgeAndDetect(
			Transaction requester,
			Transaction holder) {

		if (requester == null ||
				holder == null ||
				requester == holder) {
			return false;
		}

		synchronized (graphMonitor) {

			waitingGraph
					.computeIfAbsent(
							requester,
							k -> Collections.newSetFromMap(
									new IdentityHashMap<>()))
					.add(holder);

			List<Transaction> path = new ArrayList<>();

			Set<Transaction> visited =
					Collections.newSetFromMap(
							new IdentityHashMap<>());

			if (!findPath(holder, requester, visited, path)) {
				return false;
			}

			List<Transaction> cycle = new ArrayList<>();
			cycle.add(requester);
			cycle.addAll(path);

			Transaction victim = chooseVictim(cycle);

			victimHistory.merge(victim, 1, Integer::sum);

			System.out.println("[TASK 4] DEADLOCK DETECTED");
			System.out.println("[TASK 4] Cycle: " + cycle);
			System.out.println("[TASK 4] Victim: " + victim);

			victim.requestAbort();

			removeFromGraph(victim);

			return victim == requester;
		}
	}

	private boolean findPath(
			Transaction current,
			Transaction target,
			Set<Transaction> visited,
			List<Transaction> path) {

		if (current == target) {
			path.add(current);
			return true;
		}

		if (!visited.add(current)) {
			return false;
		}

		Set<Transaction> neighbours = waitingGraph.get(current);

		if (neighbours != null) {
			for (Transaction next : neighbours) {

				if (findPath(next, target, visited, path)) {
					path.add(0, current);
					return true;
				}
			}
		}

		return false;
	}

	// Select the least frequently selected victim.
	// If tied, select the youngest transaction.
	private Transaction chooseVictim(List<Transaction> cycle) {

		Transaction chosen = null;
		int lowestCount = Integer.MAX_VALUE;

		for (Transaction candidate : cycle) {

			int count =
					victimHistory.getOrDefault(candidate, 0);

			if (chosen == null ||
					count < lowestCount ||
					(count == lowestCount &&
							candidate.timestamp > chosen.timestamp)) {

				chosen = candidate;
				lowestCount = count;
			}
		}

		return chosen;
	}

	private void removeFromGraph(Transaction transaction) {

		waitingGraph.remove(transaction);

		for (Set<Transaction> edges : waitingGraph.values()) {
			edges.remove(transaction);
		}
	}

	private void transactionAcquiredLock(Transaction transaction) {

		synchronized (graphMonitor) {
			waitingGraph.remove(transaction);
		}
	}

	void transactionFinished(Transaction transaction) {

		synchronized (graphMonitor) {
			removeFromGraph(transaction);
		}
	}

	// --------------------------------------------------
	// TASK 4: REAL CONTROLLED DEADLOCK TEST
	// --------------------------------------------------

	private class TestTransaction extends Transaction {

		private final String testName;
		private final int firstTuple;
		private final int secondTuple;
		private final CountDownLatch firstLocksAcquired;

		private double[] firstBeforeImage;
		private volatile boolean rollbackSuccessful = false;

		TestTransaction(
				String testName,
				int firstTuple,
				int secondTuple,
				CountDownLatch firstLocksAcquired) {

			this.testName = testName;
			this.firstTuple = firstTuple;
			this.secondTuple = secondTuple;
			this.firstLocksAcquired = firstLocksAcquired;
		}

		@Override
		public void run() {

			try {
				begin_of_transaction();

				// Acquire the first lock.
				getWriteLock(firstTuple, this);

				if (isAbortRequested()) {
					rollback();
					return;
				}

				// Modify the first tuple and save its before-image.
				firstBeforeImage =
						update(firstTuple, 100, 999.0);

				// Wait until both transactions hold their first locks.
				firstLocksAcquired.countDown();
				firstLocksAcquired.await();

				// Request the second lock. This creates the deadlock cycle.
				getWriteLock(secondTuple, this);

				if (isAbortRequested()) {
					rollback();
					return;
				}

				// Acquire the second lock but do not modify its tuple.
				System.out.println(
						"[TEST] " + testName + " committed.");

				releaseAllLocks();

			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
				requestAbort();
				rollback();
			}
		}

		@Override
		public synchronized boolean rollback() {

			if (isRolledBack()) {
				return rollbackSuccessful;
			}

			boolean restored = true;

			// Restore the first tuple while its write lock is held.
			if (firstBeforeImage != null) {

				if (myWriteLocks().contains(firstTuple)) {

					restoreOldTupleValues(
							firstBeforeImage,
							firstTuple);

					restored = Arrays.equals(
							firstBeforeImage,
							getTuple(firstTuple));

				} else {
					restored = false;
				}
			}

			releaseAllLocks();

			rollbackSuccessful = restored;
			isRolledBack.set(true);

			System.out.println(
					"[TEST] " + testName
							+ " rollback "
							+ (restored ? "VERIFIED" : "FAILED"));

			return restored;
		}

		private void releaseAllLocks() {

			List<Integer> locksToRelease;

			synchronized (myWriteLocks()) {
				locksToRelease =
						new ArrayList<>(myWriteLocks());
			}

			for (int tid : locksToRelease) {
				releaseWriteLock(tid);
			}

			transactionFinished(this);
		}

		boolean wasRollbackSuccessful() {
			return rollbackSuccessful;
		}

		@Override
		public String toString() {
			return testName;
		}
	}

	private void runControlledDeadlockTest() {

		System.out.println();
		System.out.println("=== TASK 4 REAL DEADLOCK TEST ===");

		// Save the original tuple values.
		double[] originalTuple0 = getTuple(0).clone();
		double[] originalTuple1 = getTuple(1).clone();

		CountDownLatch firstLocksAcquired =
				new CountDownLatch(2);

		// T1 locks tuple 0, then requests tuple 1.
		TestTransaction t1 =
				new TestTransaction(
						"T1", 0, 1, firstLocksAcquired);

		// T2 locks tuple 1, then requests tuple 0.
		TestTransaction t2 =
				new TestTransaction(
						"T2", 1, 0, firstLocksAcquired);

		Thread thread1 = new Thread(t1, "Task4-test-T1");
		Thread thread2 = new Thread(t2, "Task4-test-T2");

		thread1.start();
		thread2.start();

		try {
			thread1.join(15000);
			thread2.join(15000);

			if (thread1.isAlive() || thread2.isAlive()) {

				thread1.interrupt();
				thread2.interrupt();

				System.out.println(
						"[TEST FAILED] Test threads did not finish in time.");

				return;
			}

		} catch (InterruptedException e) {

			Thread.currentThread().interrupt();

			System.out.println("[TEST FAILED] Test was interrupted.");

			return;
		}

		boolean cycleDetected =
				t1.isAbortRequested() || t2.isAbortRequested();

		TestTransaction victim =
				t1.isAbortRequested() ? t1 : t2;

		boolean rollbackVerified =
				victim.isRolledBack()
						&& victim.wasRollbackSuccessful();

		// Check only the tuple belonging to the aborted transaction.
		int victimTuple = victim == t1 ? 0 : 1;

		double[] originalVictimTuple =
				victimTuple == 0
						? originalTuple0
						: originalTuple1;

		boolean victimTupleRestored = Arrays.equals(
				originalVictimTuple,
				getTuple(victimTuple));

		boolean locksReleased =
				rowLocks[0].availablePermits() == numTasks
						&& rowLocks[1].availablePermits() == numTasks;

		System.out.println();
		System.out.println("=== TEST RESULTS ===");

		System.out.println("Cycle detected: " + cycleDetected);
		System.out.println("Victim: " + victim);
		System.out.println("Rollback verified: " + rollbackVerified);
		System.out.println("Victim tuple restored: " + victimTupleRestored);
		System.out.println("Both locks released: " + locksReleased);

		if (cycleDetected
				&& rollbackVerified
				&& victimTupleRestored
				&& locksReleased) {

			System.out.println();
			System.out.println("[TEST PASSED]");

		} else {

			System.out.println();
			System.out.println("[TEST FAILED]");
		}

		synchronized (graphMonitor) {
			waitingGraph.clear();
		}
	}

	// --------------------------------------------------
	// READ LOCKS
	// --------------------------------------------------

	public void getReadLock(final int tid, Transaction t) {

		long lastMessage = System.currentTimeMillis();

		try {
			while (!t.isAbortRequested()) {

				if (rowLocks[tid].tryAcquire(
						LOCK_WAIT_MILLIS,
						TimeUnit.MILLISECONDS)) {

					if (t.isAbortRequested()) {
						rowLocks[tid].release();
						return;
					}

					t.readLockGranted(tid);
					transactionAcquiredLock(t);
					return;
				}

				Transaction writer = writeLockOwners.get(tid);

				if (deadlockDetection) {

					if (writer != null &&
							writer != t &&
							addWaitEdgeAndDetect(t, writer)) {
						return;
					}

				} else {
					handleConflict(t, writer);
				}

				if (System.currentTimeMillis() - lastMessage
						>= TIME_OUT * 1000) {

					System.out.println(
							t + " Waiting for read lock of tuple " + tid);

					lastMessage = System.currentTimeMillis();
				}
			}

		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			t.requestAbort();
		}
	}

	public void releaseReadLock(final int tid, Transaction t) {

		t.readLockReleased(tid);
		rowLocks[tid].release();
		transactionFinished(t);
	}

	public void releaseReadLock(final int tid) {
		rowLocks[tid].release();
	}

	// --------------------------------------------------
	// WRITE LOCKS
	// --------------------------------------------------

	public void getWriteLock(final int tid, Transaction t) {

		long lastMessage = System.currentTimeMillis();

		try {
			while (!t.isAbortRequested()) {

				if (rowLocks[tid].tryAcquire(
						numTasks,
						LOCK_WAIT_MILLIS,
						TimeUnit.MILLISECONDS)) {

					if (t.isAbortRequested()) {
						rowLocks[tid].release(numTasks);
						return;
					}

					writeLockOwners.put(tid, t);
					t.writeLockGranted(tid);
					transactionAcquiredLock(t);
					return;
				}

				Transaction writer = writeLockOwners.get(tid);
				Reader reader = activeReader;

				if (deadlockDetection) {

					if (writer != null &&
							writer != t &&
							addWaitEdgeAndDetect(t, writer)) {
						return;
					}

					if (reader != null &&
							reader != t &&
							reader.holdsReadLock(tid) &&
							addWaitEdgeAndDetect(t, reader)) {
						return;
					}

				} else {

					handleConflict(t, writer);

					if (reader != null &&
							reader != t &&
							reader.holdsReadLock(tid)) {

						handleConflict(t, reader);
					}
				}

				if (System.currentTimeMillis() - lastMessage
						>= TIME_OUT * 1000) {

					System.out.println(
							t + " Waiting for write lock of tuple " + tid);

					lastMessage = System.currentTimeMillis();
				}
			}

		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			t.requestAbort();
		}
	}

	// Task 3: one non-blocking attempt to acquire an exclusive row lock.
	boolean tryAcquireAtomicWriteLock(int tid, Transaction t) {

		if (t.isAbortRequested()) {
			return false;
		}

		if (!rowLocks[tid].tryAcquire(numTasks)) {
			return false;
		}

		if (t.isAbortRequested()) {
			rowLocks[tid].release(numTasks);
			return false;
		}

		writeLockOwners.put(tid, t);
		t.writeLockGranted(tid);

		return true;
	}

	public void releaseWriteLock(final int tid) {

		Transaction owner = writeLockOwners.remove(tid);

		rowLocks[tid].release(numTasks);

		if (owner != null) {
			owner.writeLockReleased(tid);
			transactionFinished(owner);
		}
	}

	void upgrateReadToWriteLock(final int tid) {

		try {
			Semaphore semaphore = rowLocks[tid];

			if (semaphore.availablePermits() == numTasks) {
				System.err.println(
						"No read lock appears to be held on tuple " + tid);
			}

			semaphore.acquire(numTasks - 1);

		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
	}

	void downgrateWriteToReadLock(final int tid) {

		Semaphore semaphore = rowLocks[tid];

		if (semaphore.availablePermits() != 0) {
			System.err.println(
					"There are permits left; no exclusive lock on tuple " + tid);
		}

		semaphore.release(numTasks - 1);
	}
}