
package adb_homework_4;

public class Task2WriterRetryTest {

    private static final int NUMBER_OF_QUERIES = 20;
    private static final long START_TIMEOUT_MS = 10000;
    private static final long FINISH_TIMEOUT_MS = 30000;

    public static void main(String[] args) throws InterruptedException {

        // Configure a controlled Task 2 workload.
        LockingTable.numTasks = 2;
        LockingTable.numQueriesPerTask = NUMBER_OF_QUERIES;
        LockingTable.timestampPolicy = LockingTable.YOUNGER_WINS;
        LockingTable.task1Mode = false;
        LockingTable.deadlockDetection = false;
        LockingTable.atomicLockAcquisition = false;

        System.out.println();
        System.out.println("======================================");
        System.out.println("TASK 2 REAL WRITER RETRY TEST");
        System.out.println("Policy: YOUNGER WINS");
        System.out.println("Writers: 2");
        System.out.println("Queries per writer: " + NUMBER_OF_QUERIES);
        System.out.println("======================================");

        LockingTable table =
                new LockingTable(LockingTable.REPEATABLE_READ);

        // Construct the older transaction first so it receives
        // the smaller timestamp.
        Writer olderWriter = new Writer(0, table);
        Writer youngerWriter = new Writer(1, table);

        // Force both real Writer objects to update the same tuples,
        // in the same order. This creates a predictable conflict.
        for (int i = 0; i < NUMBER_OF_QUERIES; i++) {
            olderWriter.ids_to_update[i] = i;
            youngerWriter.ids_to_update[i] = i;
        }

        Thread olderThread =
                new Thread(olderWriter, "Older-Writer");

        Thread youngerThread =
                new Thread(youngerWriter, "Younger-Writer");

        System.out.println();
        System.out.println("[TEST] Starting the older writer first.");

        olderThread.start();

        // Wait until the older writer has modified tuple 0.
        // It still holds its write lock while processing the
        // remaining tuples.
        long deadline =
                System.currentTimeMillis() + START_TIMEOUT_MS;

        boolean olderHasStarted = false;

        while (System.currentTimeMillis() < deadline) {

            if (table.getTuple(0)[LockingTable.MODIFIED_BY] == 0) {
                olderHasStarted = true;
                break;
            }

            if (!olderThread.isAlive()) {
                break;
            }

            Thread.sleep(2);
        }

        if (!olderHasStarted) {
            olderThread.interrupt();
            olderThread.join(5000);

            throw new IllegalStateException(
                    "Older writer did not modify tuple 0 in time.");
        }

        System.out.println(
                "[TEST] Older writer modified tuple 0 and holds its lock.");

        System.out.println(
                "[TEST] Starting the younger writer.");

        youngerThread.start();

        // Wait for both real Writer transactions to finish.
        olderThread.join(FINISH_TIMEOUT_MS);
        youngerThread.join(FINISH_TIMEOUT_MS);

        if (olderThread.isAlive() || youngerThread.isAlive()) {

            olderThread.interrupt();
            youngerThread.interrupt();

            throw new IllegalStateException(
                    "Writer test did not finish within the timeout.");
        }

        // Under Younger Wins, the older writer should be aborted,
        // roll back, and retry. The younger writer commits first;
        // the older writer then retries and commits last.
        boolean bothCommitted =
                olderWriter.comitted.get()
                        && youngerWriter.comitted.get();

        boolean allTuplesFinallyWrittenByOlderWriter = true;

        for (int i = 0; i < NUMBER_OF_QUERIES; i++) {

            if (table.getTuple(i)[LockingTable.MODIFIED_BY] != 0) {
                allTuplesFinallyWrittenByOlderWriter = false;
                break;
            }
        }

        boolean noLocksRemain =
                !olderWriter.hasLocks()
                        && !youngerWriter.hasLocks();

        boolean bothTasksFinished =
                table.tasksFinished.get() == 2;

        boolean passed =
                bothCommitted
                        && allTuplesFinallyWrittenByOlderWriter
                        && noLocksRemain
                        && bothTasksFinished;

        System.out.println();
        System.out.println("========== FINAL RESULTS ==========");
        System.out.println("Older writer committed: "
                + olderWriter.comitted.get());

        System.out.println("Younger writer committed: "
                + youngerWriter.comitted.get());

        System.out.println("Final tuples written by older writer: "
                + allTuplesFinallyWrittenByOlderWriter);

        System.out.println("All writer locks released: "
                + noLocksRemain);

        System.out.println("Both writer tasks finished: "
                + bothTasksFinished);

        System.out.println("------------------------------------");

        if (passed) {
            System.out.println("[TASK 2 WRITER RETRY TEST PASSED]");
        } else {
            System.out.println("[TASK 2 WRITER RETRY TEST FAILED]");
        }

        System.out.println("====================================");

        if (!passed) {
            throw new IllegalStateException(
                    "Real Writer retry test failed. Inspect the output.");
        }
    }
}
