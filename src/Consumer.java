public class Consumer implements Runnable {

    private final JobQueueInterface queue;
    private final int consumerId;
    private final int delayMs;

    public Consumer(JobQueueInterface queue, int consumerId, int delayMs) {

        this.queue = queue;
        this.consumerId = consumerId;
        this.delayMs = delayMs;
    }

    @Override
    public void run() {

        while (true) {

            try {
                // removes a job from the queue
                Job job = queue.take("C" + consumerId);

                // stops when a STOP job is received
                if (job.stop) {
                    break;
                }

                // process the job outside the queue lock
                if (delayMs > 0) {
                    Thread.sleep((long) job.units * delayMs);
                }

                // record the completed job
                queue.complete(job, "C" + consumerId);

            } catch (InterruptedException e) {
                // restores the interrupted status
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
