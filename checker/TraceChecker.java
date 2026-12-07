import java.io.BufferedReader;
import java.io.FileReader;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Queue;
import java.util.Set;

public class TraceChecker {

    public static void main(String[] args) {

        if (args.length != 2) {
            System.out.println(
                "Usage: java TraceChecker configFile eventsFile"
            );
            System.exit(1);
        }

        try {
            checkTrace(args[0], args[1]);

            System.out.println("PASS: Trace is valid.");

        } catch (Exception e) {

            System.out.println("FAIL: " + e.getMessage());

            System.exit(1);
        }
    }

    // this reads the configuration and checks the event trace
    public static void checkTrace(String configFile, String eventsFile)
            throws Exception {

        Config config = Config.load(configFile);

        // this stores jobs waiting in the queue
        Queue<String> queue = new ArrayDeque<>();

        // and this keeps track of jobs that were added and completed
        Set<String> enqueuedJobs = new HashSet<>();
        Set<String> completedJobs = new HashSet<>();

        // this keeps track of consumers that received STOP
        Set<String> stoppedConsumers = new HashSet<>();

        // this is for storing the job currently being processed by each consumer
        Map<String, String> processing = new HashMap<>();

        int expectedSequence = 1;
        int occupancy = 0;

        int resultSum = 0;
        int produced = 0;
        int dequeued = 0;
        int completed = 0;

        int stopEnqueued = 0;
        int stopRemoved = 0;

        boolean stopStarted = false;

        try (BufferedReader reader =
                     new BufferedReader(new FileReader(eventsFile))) {

            // checks the CSV header
            String header = reader.readLine();

            if (!"seq,actor,event,job_id,occupancy,result".equals(header)) {
                throw new Exception("Incorrect CSV header.");
            }

            String line;

            // reads each event one at a time
            while ((line = reader.readLine()) != null) {

                String[] parts = line.split(",", -1);

                if (parts.length != 6) {
                    throw new Exception(
                        "Invalid CSV row at event " + expectedSequence
                    );
                }

                int sequence = Integer.parseInt(parts[0]);
                String actor = parts[1];
                String event = parts[2];
                String jobId = parts[3];
                int recordedOccupancy = Integer.parseInt(parts[4]);
                String result = parts[5];

                // to sure event numbers are consecutive
                if (sequence != expectedSequence) {
                    throw new Exception(
                        "Incorrect sequence at event " + expectedSequence
                    );
                }

                expectedSequence++;

                // checking a producer adding a real job
                if (event.equals("ENQ")) {

                    if (stopStarted) {
                        throw new Exception(
                            "Real job enqueued after shutdown began."
                        );
                    }

                    if (!actor.startsWith("P")) {
                        throw new Exception(
                            "ENQ must be performed by a producer."
                        );
                    }

                    int producerId =
                        Integer.parseInt(actor.substring(1));

                    int jobNumber = Integer.parseInt(jobId);

                    if (producerId < 0 ||
                        producerId >= config.producers) {

                        throw new Exception("Invalid producer ID.");
                    }

                    if (jobNumber < 1 || jobNumber > config.jobs) {
                        throw new Exception("Invalid job ID.");
                    }

                    // checks that the correct producer created the job
                    if ((jobNumber - 1) % config.producers != producerId) {
                        throw new Exception(
                            "Wrong producer created job " + jobId
                        );
                    }

                    if (!result.equals("-")) {
                        throw new Exception("ENQ result must be '-'.");
                    }

                    // rejects duplicate jobs
                    if (!enqueuedJobs.add(jobId)) {
                        throw new Exception(
                            "Duplicate ENQ for job " + jobId
                        );
                    }

                    queue.add(jobId);
                    occupancy++;
                    produced++;

                }

                // checks a consumer removing a real job
                else if (event.equals("DEQ")) {

                    checkConsumer(actor, config.consumers);

                    String expectedJob = queue.poll();

                    if (expectedJob == null ||
                        !expectedJob.equals(jobId)) {

                        throw new Exception(
                            "FIFO violation at DEQ for " + jobId
                        );
                    }

                    if (!result.equals("-")) {
                        throw new Exception("DEQ result must be '-'.");
                    }

                    if (processing.containsKey(actor)) {
                        throw new Exception(
                            "Consumer took another job before completing the previous one."
                        );
                    }

                    processing.put(actor, jobId);

                    occupancy--;
                    dequeued++;

                }

                // checks a consumer completing a real job
                else if (event.equals("DONE")) {

                    checkConsumer(actor, config.consumers);

                    String currentJob = processing.get(actor);

                    if (currentJob == null ||
                        !currentJob.equals(jobId)) {

                        throw new Exception(
                            "DONE does not match the consumer's current job."
                        );
                    }

                    int id = Integer.parseInt(jobId);

                    int payload =
                        (37 * id + 11 * config.seed) % 1000;

                    int units =
                        1 + ((id + config.seed) % 5);

                    int expectedResult =
                        payload * units + id;

                    if (Integer.parseInt(result) != expectedResult) {
                        throw new Exception(
                            "Incorrect result for job " + jobId
                        );
                    }

                    if (!completedJobs.add(jobId)) {
                        throw new Exception(
                            "Duplicate DONE for job " + jobId
                        );
                    }

                    processing.remove(actor);

                    completed++;
                    resultSum += expectedResult;

                }

                // check MAIN adding a shutdown job
                else if (event.equals("STOP_ENQ")) {

                    if (!actor.equals("MAIN")) {
                        throw new Exception(
                            "STOP_ENQ must be performed by MAIN."
                        );
                    }

                    stopStarted = true;

                    if (!jobId.matches("STOP[1-8]")) {
                        throw new Exception("Invalid STOP job ID.");
                    }

                    if (!result.equals("-")) {
                        throw new Exception(
                            "STOP_ENQ result must be '-'."
                        );
                    }

                    queue.add(jobId);

                    occupancy++;
                    stopEnqueued++;

                }

                // checks a consumer removing a shutdown job
                else if (event.equals("STOP_GET")) {

                    checkConsumer(actor, config.consumers);

                    if (processing.containsKey(actor)) {
                        throw new Exception(
                            "Consumer stopped before completing its job."
                        );
                    }

                    String expectedStop = queue.poll();

                    if (expectedStop == null ||
                        !expectedStop.equals(jobId)) {

                        throw new Exception(
                            "FIFO violation during STOP_GET."
                        );
                    }

                    if (!jobId.matches("STOP[1-8]")) {
                        throw new Exception("Invalid STOP job ID.");
                    }

                    if (!result.equals("-")) {
                        throw new Exception(
                            "STOP_GET result must be '-'."
                        );
                    }

                    if (!stoppedConsumers.add(actor)) {
                        throw new Exception(
                            "Consumer received more than one STOP."
                        );
                    }

                    occupancy--;
                    stopRemoved++;

                }

                else {
                    throw new Exception("Unknown event: " + event);
                }

                // checks the queue's physical occupancy
                if (occupancy < 0 || occupancy > config.capacity) {
                    throw new Exception(
                        "Queue occupancy outside permitted range."
                    );
                }

                // compares the calculated occupancy with CSV occupancy
                if (recordedOccupancy != occupancy) {
                    throw new Exception(
                        "Incorrect occupancy at event "
                        + (expectedSequence - 1)
                    );
                }
            }
        }

        // checks the final queue state
        if (!queue.isEmpty()) {
            throw new Exception("Queue is not empty at end of trace.");
        }

        if (!processing.isEmpty()) {
            throw new Exception("Some jobs were never completed.");
        }

        // checks the real job counts
        if (produced != config.jobs ||
            dequeued != config.jobs ||
            completed != config.jobs) {

            throw new Exception(
                "Job counts do not match configuration."
            );
        }

        if (completedJobs.size() != config.jobs) {
            throw new Exception(
                "Not every job completed exactly once."
            );
        }

        //  shutdown jobs
        if (stopEnqueued != config.consumers ||
            stopRemoved != config.consumers ||
            stoppedConsumers.size() != config.consumers) {

            throw new Exception("Incorrect STOP count.");
        }

        // checks final result sum
        if (resultSum != calculateExpectedSum(config)) {
            throw new Exception("Incorrect total result sum.");
        }

        // checks total number of events
        int expectedEvents =
            3 * config.jobs + 2 * config.consumers;

        if (expectedSequence - 1 != expectedEvents) {
            throw new Exception(
                "Incorrect total number of events."
            );
        }
    }

    // checks if a consumer ID is valid
    private static void checkConsumer(
            String actor, int totalConsumers) throws Exception {

        if (!actor.startsWith("C")) {
            throw new Exception(
                "Event must be performed by a consumer."
            );
        }

        int consumerId =
            Integer.parseInt(actor.substring(1));

        if (consumerId < 0 || consumerId >= totalConsumers) {
            throw new Exception("Invalid consumer ID.");
        }
    }

    // calculates the expected total result
    private static int calculateExpectedSum(Config config) {

        int sum = 0;

        for (int id = 1; id <= config.jobs; id++) {

            Job job = Job.createJob(id, config.seed);

            sum += job.result;
        }

        return sum;
    }
}
