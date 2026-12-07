import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Semaphore;
import java.util.concurrent.locks.ReentrantLock;

// the queue that uses semaphores to control access to empty and full spaces
public class SemaphoreJobQueue implements JobQueueInterface {

    private final ArrayDeque<Job> queue = new ArrayDeque<>();

    // counts the available spaces and available jobs
    private final Semaphore empty;
    private final Semaphore full = new Semaphore(0);

    // protects the actual queue and shared information
    private final ReentrantLock lock = new ReentrantLock();

    private final int capacity;
    private final List<String> events = new ArrayList<>();

    private int sequence = 0;
    private int produced = 0;
    private int dequeued = 0;
    private int completed = 0;
    private int resultSum = 0;
    private int maxOccupancy = 0;

    public SemaphoreJobQueue(int capacity) {
        this.capacity = capacity;
        empty = new Semaphore(capacity);
    }

    // adds a job to the queue
    public void put(Job job, String actor) throws InterruptedException {

        // waits until there is an available space
        empty.acquire();

        boolean added = false;

        try {
            lock.lock();

            try {
                queue.addLast(job);
                added = true;

                // updates the highest queue occupancy
                if (queue.size() > maxOccupancy) {
                    maxOccupancy = queue.size();
                }

                // records the correct event
                if (job.stop) {
                    recordEvent(actor, "STOP_ENQ", job.id, "-", queue.size());
                } else {
                    produced++;
                    recordEvent(actor, "ENQ", job.id, "-", queue.size());
                }

            } finally {
                lock.unlock();
            }

        } finally {
            // tells a consumer that a job is available
            if (added) {
                full.release();
            } else {
                // retursn the reserved space if insertion failed
                empty.release();
            }
        }
    }

    // removes the next job from the queue
    public Job take(String actor) throws InterruptedException {

        // waits until there is a job available
        full.acquire();

        boolean removed = false;
        Job job = null;

        try {
            lock.lock();

            try {
                job = queue.removeFirst();
                removed = true;

                // records the removal
                if (job.stop) {
                    recordEvent(actor, "STOP_GET", job.id, "-", queue.size());
                } else {
                    dequeued++;
                    recordEvent(actor, "DEQ", job.id, "-", queue.size());
                }

            } finally {
                lock.unlock();
            }

        } finally {
            // tells a producer that a space is available
            if (removed) {
                empty.release();
            } else {
                // returns the reserved job permit if removal failed
                full.release();
            }
        }

        return job;
    }

    // records a job after the consumer finishes processing it
    public void complete(Job job, String actor) {

        lock.lock();

        try {
            completed++;
            resultSum += job.result;

            recordEvent(actor, "DONE", job.id,
                    String.valueOf(job.result), queue.size());

        } finally {
            lock.unlock();
        }
    }

    // saves one event in the order it happens
    private void recordEvent(String actor, String event,
                             String jobId, String result, int occupancy) {

        sequence++;

        events.add(sequence + "," + actor + "," + event + ","
                + jobId + "," + occupancy + "," + result);
    }

    // returns a copy of the event list
    public List<String> getEvents() {
        lock.lock();

        try {
            return new ArrayList<>(events);
        } finally {
            lock.unlock();
        }
    }

    public int getProduced() {
        lock.lock();
        try {
            return produced;
        } finally {
            lock.unlock();
        }
    }

    public int getDequeued() {
        lock.lock();
        try {
            return dequeued;
        } finally {
            lock.unlock();
        }
    }

    public int getCompleted() {
        lock.lock();
        try {
            return completed;
        } finally {
            lock.unlock();
        }
    }

    public int getResultSum() {
        lock.lock();
        try {
            return resultSum;
        } finally {
            lock.unlock();
        }
    }

    public int getMaxOccupancy() {
        lock.lock();
        try {
            return maxOccupancy;
        } finally {
            lock.unlock();
        }
    }
}
