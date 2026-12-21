package adb_homework_4;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Base class for a transaction and its currently held locks.
 */
public abstract class Transaction implements Runnable {

    private static final AtomicLong NEXT_TIMESTAMP = new AtomicLong(0);

    // Smaller timestamp means an older transaction.
    public final long timestamp = NEXT_TIMESTAMP.getAndIncrement();

    protected final List<Integer> myReadLocks =
            Collections.synchronizedList(new ArrayList<>());

    protected final List<Integer> myWriteLocks =
            Collections.synchronizedList(new ArrayList<>());

    protected final AtomicBoolean isRolledBack = new AtomicBoolean(false);
    protected final AtomicBoolean abortRequested = new AtomicBoolean(false);

    /**
     * Initialize the state for a transaction execution.
     */
    public boolean begin_of_transaction() {
        synchronized (myReadLocks) {
            myReadLocks.clear();
        }

        synchronized (myWriteLocks) {
            myWriteLocks.clear();
        }

        isRolledBack.set(false);
        abortRequested.set(false);

        return true;
    }

    /**
     * Return a snapshot of the currently held read locks.
     */
    public List<Integer> myReadLocks() {
        synchronized (myReadLocks) {
            return new ArrayList<>(myReadLocks);
        }
    }

    /**
     * Return a snapshot of the currently held write locks.
     */
    public List<Integer> myWriteLocks() {
        synchronized (myWriteLocks) {
            return new ArrayList<>(myWriteLocks);
        }
    }

    public abstract boolean rollback();

    public void readLockGranted(final int id) {
        synchronized (myReadLocks) {
            if (!myReadLocks.contains(id)) {
                myReadLocks.add(id);
            }
        }
    }

    public void writeLockGranted(final int id) {
        synchronized (myWriteLocks) {
            if (!myWriteLocks.contains(id)) {
                myWriteLocks.add(id);
            }
        }
    }

    public void readLockReleased(final int id) {
        synchronized (myReadLocks) {
            myReadLocks.remove(Integer.valueOf(id));
        }
    }

    public void writeLockReleased(final int id) {
        synchronized (myWriteLocks) {
            myWriteLocks.remove(Integer.valueOf(id));
        }
    }

    public boolean holdsReadLock(final int id) {
        synchronized (myReadLocks) {
            return myReadLocks.contains(id);
        }
    }

    public boolean holdsWriteLock(final int id) {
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

    public void requestAbort() {
        abortRequested.set(true);
    }

    public boolean isAbortRequested() {
        return abortRequested.get();
    }
}