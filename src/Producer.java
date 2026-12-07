public class Producer implements Runnable {

    private final JobQueueInterface queue;
    private final int producerId;
    private final int totalJobs;
    private final int totalProducers;
    private final int seed;

    public Producer(JobQueueInterface queue, int producerId,
                    int totalJobs, int totalProducers, int seed) {

        this.queue = queue;
        this.producerId = producerId;
        this.totalJobs = totalJobs;
        this.totalProducers = totalProducers;
        this.seed = seed;
    }

    @Override
    public void run() {

        // creates the jobs assigned to this producer
        for (int jobId = producerId + 1;
             jobId <= totalJobs;
             jobId += totalProducers) {

            Job job = Job.createJob(jobId, seed);

            try {
                // adds the job to the queue
                queue.put(job, "P" + producerId);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
