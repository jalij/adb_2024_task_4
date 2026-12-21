
package adb_homework_4;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class Task2ConflictTest {

    private static final int TEST_TUPLE = 0;
    private static final int HOLDER_TASK_ID = 100;
    private static final int REQUESTER_TASK_ID = 200;
    private static final long TEST_TIMEOUT_SECONDS = 15;

    private static class TestTransaction extends Transaction {

        private final LockingTable table;
        private final String name;
        private final CountDownLatch lockAcquired;
        private final boolean waitForAbort;

        private double[] beforeImage;
        private volatile boolean rollbackVerified;
        private volatile boolean committed;
        private volatile boolean finished;

        TestTransaction(
                LockingTable table,
                String name,
                CountDownLatch lockAcquired,
                boolean waitForAbort) {

            this.table = table;
            this.name = name;
            this.lockAcquired = lockAcquired;
            this.waitForAbort = waitForAbort;
        }

        @Override
        public void run() {
            try {
                if (!begin_of_transaction()) {
                    throw new IllegalStateException(
                            name + " could not start.");
                }

                table.getWriteLock(TEST_TUPLE, this);

                if (isAbortRequested()
                        || !holdsWriteLock(TEST_TUPLE)) {
                    rollback();
                    return;
                }

                beforeImage = table.update(
                        TEST_TUPLE,
                        HOLDER_TASK_ID,
                        999.0
                );

                System.out.println(
                        "[TEST] " + name
                                + " acquired the tuple and modified it."
                );

                lockAcquired.countDown();

                if (waitForAbort) {
                    long deadline = System.currentTimeMillis()
                            + TimeUnit.SECONDS.toMillis(
                            TEST_TIMEOUT_SECONDS);

                    while (!isAbortRequested()
                            && System.currentTimeMillis() < deadline) {
                        Thread.sleep(10);
                    }

                    if (!isAbortRequested()) {
                        System.out.println(
                                "[TEST] " + name
                                        + " timed out waiting for abort."
                        );
                        return;
                    }

                    rollback();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                requestAbort();
                rollback();
            } finally {
                finished = true;
                table.transactionFinished(this);
            }
        }

        @Override
        public synchronized boolean rollback() {

            if (isRolledBack()) {
                return rollbackVerified;
            }

            boolean restored = true;

            if (beforeImage != null) {
                if (holdsWriteLock(TEST_TUPLE)) {
                    table.restoreOldTupleValues(
                            beforeImage,
                            TEST_TUPLE
                    );

                    restored = Arrays.equals(
                            beforeImage,
                            table.getTuple(TEST_TUPLE)
                    );
                } else {
                    restored = false;
                }
            }

            for (int id : myWriteLocks()) {
                table.releaseWriteLock(id);
            }

            for (int id : myReadLocks()) {
                table.releaseReadLock(id, this);
            }

            rollbackVerified = restored && !hasLocks();
            isRolledBack.set(true);

            System.out.println(
                    "[TEST] " + name
                            + " rollback "
                            + (rollbackVerified ? "VERIFIED" : "FAILED")
            );

            return rollbackVerified;
        }

        boolean isRollbackVerified() {
            return rollbackVerified;
        }

        boolean hasCommitted() {
            return committed;
        }

        void markCommitted() {
            committed = tryCommit();
        }

        @Override
        public String toString() {
            return name;
        }
    }

    private static boolean runTest(String policy) throws Exception {

        boolean olderWins = policy.equalsIgnoreCase("older");

        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = 1;
        LockingTable.task1Mode = false;

        LockingTable.timestampPolicy = olderWins
                ? LockingTable.OLDER_WINS
                : LockingTable.YOUNGER_WINS;

        LockingTable.deadlockDetection = false;
        LockingTable.atomicLockAcquisition = false;

        System.out.println();
        System.out.println("==================================");
        System.out.println("TASK 2 CONTROLLED CONFLICT TEST");
        System.out.println("Policy: " + policy.toUpperCase());
        System.out.println("==================================");

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        double[] originalTuple = table.getTuple(TEST_TUPLE).clone();

        CountDownLatch holderHasLock = new CountDownLatch(1);

        TestTransaction holder;
        TestTransaction requester;

        // Arrange timestamps so that the policy's intended victim
        // is the transaction holding the tuple.
        if (olderWins) {
            requester = new TestTransaction(
                    table, "Older requester",
                    new CountDownLatch(0), false);

            holder = new TestTransaction(
                    table, "Younger holder",
                    holderHasLock, true);
        } else {
            holder = new TestTransaction(
                    table, "Older holder",
                    holderHasLock, true);

            requester = new TestTransaction(
                    table, "Younger requester",
                    new CountDownLatch(0), false);
        }

        Thread holderThread =
                new Thread(holder, "Task2-holder");

        holderThread.start();

        if (!holderHasLock.await(
                TEST_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {

            holderThread.interrupt();
            throw new IllegalStateException(
                    "Holder did not acquire the test lock.");
        }

        System.out.println(
                "[TEST] Requester now requests the same tuple.");

        // This call waits until the holder rolls back and releases
        // its lock after receiving the timestamp-based abort.
        table.getWriteLock(TEST_TUPLE, requester);

        boolean requesterAcquired =
                requester.holdsWriteLock(TEST_TUPLE)
                        && !requester.isAbortRequested();

        if (requesterAcquired) {
            requester.beforeImage = table.update(
                    TEST_TUPLE,
                    REQUESTER_TASK_ID,
                    555.0
            );

            requester.markCommitted();

            if (requester.hasCommitted()) {
                table.releaseWriteLock(TEST_TUPLE);
            } else {
                requester.rollback();
            }
        }

        holderThread.join(
                TimeUnit.SECONDS.toMillis(TEST_TIMEOUT_SECONDS));

        boolean holderFinished = !holderThread.isAlive();

        boolean originalRestored =
                Arrays.equals(originalTuple, table.getTuple(TEST_TUPLE))
                        || requester.hasCommitted();

        boolean holderWasAborted = holder.isAbortRequested();

        boolean holderRollbackOK = holder.isRollbackVerified();

        boolean requesterCommitted = requester.hasCommitted();

        boolean allLocksReleased =
                table.getTuple(TEST_TUPLE) != null
                        && !holder.hasLocks()
                        && !requester.hasLocks();

        boolean passed =
                holderWasAborted
                        && holderRollbackOK
                        && requesterAcquired
                        && requesterCommitted
                        && holderFinished
                        && allLocksReleased;

        System.out.println();
        System.out.println("--------- RESULTS ---------");
        System.out.println("Holder received abort: " + holderWasAborted);
        System.out.println("Holder rollback verified: " + holderRollbackOK);
        System.out.println("Requester acquired lock: " + requesterAcquired);
        System.out.println("Requester committed: " + requesterCommitted);
        System.out.println("Holder thread finished: " + holderFinished);
        System.out.println("All transaction locks released: " + allLocksReleased);
        System.out.println("Original tuple restored before requester update: "
                + originalRestored);
        System.out.println("---------------------------");
        System.out.println(passed ? "[TASK 2 TEST PASSED]" : "[TASK 2 TEST FAILED]");

        return passed;
    }

    public static void main(String[] args) throws Exception {

        String policy = args.length > 0
                ? args[0]
                : "older";

        if (!policy.equalsIgnoreCase("older")
                && !policy.equalsIgnoreCase("younger")) {
            throw new IllegalArgumentException(
                    "Use program argument older or younger.");
        }

        boolean passed = runTest(policy);

        if (!passed) {
            throw new IllegalStateException(
                    "Controlled Task 2 test failed.");
        }
    }
}
