import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class JobQueue implements JobQueueInterface {

    // stores the jobs in FIFO order
    private final ArrayDeque<Job> queue = new ArrayDeque<>();

    // this protects the queue and shared information
    private final ReentrantLock lock = new ReentrantLock();

    // produces have to wait when the queue is full
    private final Condition notFull = lock.newCondition();

    // consumers have to wait when the queue is empty
    private final Condition notEmpty = lock.newCondition();

    // max number of jobs allowed in the queue
    private final int capacity;

    // stores the events in the order they happen
    private final List<String> events = new ArrayList<>();

    // keeps track of the event sequence number
    private int sequence = 0;

    // stores queue statistics
    private int produced = 0;
    private int dequeued = 0;
    private int completed = 0;
    private int resultSum = 0;
    private int maxOccupancy = 0;

    // creates a queue with the selected capacity
    public JobQueue(int capacity) {
        this.capacity = capacity;
    }

    // thsi adds a job to the queue
    public void put(Job job, String actor) throws InterruptedException {

        lock.lock();

        try {
            // waits while the queue is full
            while (queue.size() >= capacity) {
                notFull.await();
            }

            // adds the job to the back of the queue
            queue.addLast(job);

            // updates the maximum queue size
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

            // wakes up a consumer waiting for a job
            notEmpty.signal();

        } finally {
            lock.unlock();
        }
    }

    // removes a job from the front of the queue
    public Job take(String actor) throws InterruptedException {

        lock.lock();

        try {
            // wait while the queue is empty
            while (queue.isEmpty()) {
                notEmpty.await();
            }

            // removes the oldest job
            Job job = queue.removeFirst();

            // records the correct event
            if (job.stop) {
                recordEvent(actor, "STOP_GET", job.id, "-", queue.size());
            } else {
                dequeued++;
                recordEvent(actor, "DEQ", job.id, "-", queue.size());
            }

            // wakes up a producer waiting for space
            notFull.signal();

            return job;

        } finally {
            lock.unlock();
        }
    }

    // records that a consumer has finished processing a job
    public void complete(Job job, String actor) {

        lock.lock();

        try {
            completed++;
            resultSum += job.result;

            // records DONE before the consumer takes another job
            recordEvent(
                actor,
                "DONE",
                job.id,
                String.valueOf(job.result),
                queue.size()
            );

        } finally {
            lock.unlock();
        }
    }

    // adds an event to the log while the queue lock is held
    private void recordEvent(String actor, String event,
                             String jobId, String result, int occupancy) {

        sequence++;

        String line = sequence + ","
                + actor + ","
                + event + ","
                + jobId + ","
                + occupancy + ","
                + result;

        events.add(line);
    }

    // returns a copy of the event log
    public List<String> getEvents() {

        lock.lock();

        try {
            return new ArrayList<>(events);
        } finally {
            lock.unlock();
        }
    }

    // returns the number of real jobs produced
    public int getProduced() {
        lock.lock();
        try {
            return produced;
        } finally {
            lock.unlock();
        }
    }

    // returns the number of real jobs removed
    public int getDequeued() {
        lock.lock();
        try {
            return dequeued;
        } finally {
            lock.unlock();
        }
    }

    // returns the number of completed real jobs
    public int getCompleted() {
        lock.lock();
        try {
            return completed;
        } finally {
            lock.unlock();
        }
    }

    // returms the sum of the completed job results
    public int getResultSum() {
        lock.lock();
        try {
            return resultSum;
        } finally {
            lock.unlock();
        }
    }

    // returns the largest queue size reached
    public int getMaxOccupancy() {
        lock.lock();
        try {
            return maxOccupancy;
        } finally {
            lock.unlock();
        }
    }
}
