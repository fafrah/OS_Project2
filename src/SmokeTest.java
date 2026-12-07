public class SmokeTest {

    public static void main(String[] args) {

        // creating the first worker
        Thread worker1 = new Thread(() -> {
            System.out.println("Worker 1 is running");
        });

        // creating the second worker
        Thread worker2 = new Thread(() -> {
            System.out.println("Worker 2 is running");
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

        // this prints after both workers finish
        System.out.println("Main thread is finished");
    }
}
