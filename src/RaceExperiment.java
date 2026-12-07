import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.locks.ReentrantLock;

public class RaceExperiment {

    // keeps track of the event numbers in the trace
    private static int eventNumber = 0;

    // prints numbered events in order
    private static synchronized void log(String message) {
        eventNumber++;
        System.out.println(eventNumber + ". " + message);
    }

    public static void main(String[] args) {

        // runs the race condition experiment
        System.out.println("===== FORCED RACE EXPERIMENT =====");

        runRace();

        System.out.println();

        // runs the repaired experiment
        System.out.println("===== REPAIRED RACE EXPERIMENT =====");

        runRepair();
    }

    // creates a race condition between two workers
    private static void runRace() {

        // shared counter starts at zero
        AtomicInteger counter = new AtomicInteger(0);

        // makes both workers wait until they have read the counter
        CyclicBarrier barrier = new CyclicBarrier(2);

        eventNumber = 0;

        Thread worker1 = new Thread(() -> {

            // reading the shared counter
            int value = counter.get();
            log("Worker 1 reads " + value);

            try {
                // waiting for the other worker to read
                barrier.await();

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;

            } catch (BrokenBarrierException e) {
                System.out.println("Barrier was broken");
                return;
            }

            // adding one to the private value
            int newValue = value + 1;

            // writing the new value
            counter.set(newValue);
            log("Worker 1 writes " + newValue);
        });

        Thread worker2 = new Thread(() -> {

            // reading the shared counter
            int value = counter.get();
            log("Worker 2 reads " + value);

            try {
                // waiting for the other worker to read
                barrier.await();

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;

            } catch (BrokenBarrierException e) {
                System.out.println("Barrier was broken");
                return;
            }

            // adding one to the private value
            int newValue = value + 1;

            // writing the new value
            counter.set(newValue);
            log("Worker 2 writes " + newValue);
        });

        // starting both workers
        worker1.start();
        worker2.start();

        try {
            // waiting for both workers to finish
            worker1.join();
            worker2.join();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Main thread was interrupted");
            return;
        }

        System.out.println("Final counter: " + counter.get());
        System.out.println("Expected counter: 1");
    }

    // repairs the race condition using a lock
    private static void runRepair() {

        // shared counter starts at zero
        AtomicInteger counter = new AtomicInteger(0);

        // creates a lock to protect the counter
        ReentrantLock lock = new ReentrantLock();

        eventNumber = 0;

        Thread worker1 = new Thread(() -> {

            // locking before accessing the counter
            lock.lock();

            try {
                int value = counter.get();
                log("Worker 1 reads " + value);

                int newValue = value + 1;

                counter.set(newValue);
                log("Worker 1 writes " + newValue);

            } finally {
                // releasing the lock
                lock.unlock();
            }
        });

        Thread worker2 = new Thread(() -> {

            // locking before accessing the counter
            lock.lock();

            try {
                int value = counter.get();
                log("Worker 2 reads " + value);

                int newValue = value + 1;

                counter.set(newValue);
                log("Worker 2 writes " + newValue);

            } finally {
                // releasing the lock
                lock.unlock();
            }
        });

        // starting both workers
        worker1.start();
        worker2.start();

        try {
            // waiting for both workers to finish
            worker1.join();
            worker2.join();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("Main thread was interrupted");
            return;
        }

        System.out.println("Final counter: " + counter.get());
        System.out.println("Expected counter: 2");
    }
}
