package adb_homework_4;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public abstract class Transaction implements Runnable {

    private static final AtomicLong NEXT_TIMESTAMP = new AtomicLong(0);

    public final long timestamp = NEXT_TIMESTAMP.getAndIncrement();

    protected final List<Integer> myReadLocks =
            Collections.synchronizedList(new ArrayList<>());

    protected final List<Integer> myWriteLocks =
            Collections.synchronizedList(new ArrayList<>());

    protected final AtomicBoolean isRolledBack =
            new AtomicBoolean(false);

    protected final AtomicBoolean abortRequested =
            new AtomicBoolean(false);

    private boolean transactionCommitted = false;

    /**
     * Starts a fresh attempt.
     * A transaction must not restart while it still owns locks.
     */
    public synchronized boolean begin_of_transaction() {

        if (hasLocks()) {
            System.err.println(
                    "Cannot restart transaction while locks are still held."
            );
            return false;
        }

        synchronized (myReadLocks) {
            myReadLocks.clear();
        }

        synchronized (myWriteLocks) {
            myWriteLocks.clear();
        }

        isRolledBack.set(false);
        abortRequested.set(false);
        transactionCommitted = false;

        return true;
    }

    /**
     * Atomically decides whether this transaction may commit.
     * An abort request and a commit decision cannot win simultaneously.
     */
    public synchronized boolean tryCommit() {

        if (abortRequested.get() || isRolledBack.get()) {
            return false;
        }

        transactionCommitted = true;
        return true;
    }

    public synchronized boolean isCommitted() {
        return transactionCommitted;
    }

    public List<Integer> myReadLocks() {
        synchronized (myReadLocks) {
            return new ArrayList<>(myReadLocks);
        }
    }

    public List<Integer> myWriteLocks() {
        synchronized (myWriteLocks) {
            return new ArrayList<>(myWriteLocks);
        }
    }

    public abstract boolean rollback();

    public void readLockGranted(int id) {
        synchronized (myReadLocks) {
            if (!myReadLocks.contains(id)) {
                myReadLocks.add(id);
            }
        }
    }

    public void writeLockGranted(int id) {
        synchronized (myWriteLocks) {
            if (!myWriteLocks.contains(id)) {
                myWriteLocks.add(id);
            }
        }
    }

    public void readLockReleased(int id) {
        synchronized (myReadLocks) {
            myReadLocks.remove(Integer.valueOf(id));
        }
    }

    public void writeLockReleased(int id) {
        synchronized (myWriteLocks) {
            myWriteLocks.remove(Integer.valueOf(id));
        }
    }

    public boolean holdsReadLock(int id) {
        synchronized (myReadLocks) {
            return myReadLocks.contains(id);
        }
    }

    public boolean holdsWriteLock(int id) {
        synchronized (myWriteLocks) {
            return myWriteLocks.contains(id);
        }
    }

    public boolean hasLocks() {

        synchronized (myReadLocks) {
            if (!myReadLocks.isEmpty()) {
                return true;
            }
        }

        synchronized (myWriteLocks) {
            return !myWriteLocks.isEmpty();
        }
    }

    public boolean isRolledBack() {
        return isRolledBack.get();
    }

    /**
     * Requests a cooperative abort.
     * A transaction that has already committed cannot be aborted.
     */
    public synchronized void requestAbort() {

        if (!transactionCommitted && !isRolledBack.get()) {
            abortRequested.set(true);
        }
    }

    public boolean isAbortRequested() {
        return abortRequested.get();
    }
}