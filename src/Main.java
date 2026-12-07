import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

// runs the producer and consumer program
public class Main {

    public static void main(String[] args) {

        if (args.length != 3) {
            System.out.println("Usage: java Main cv|sem configFile eventsFile");
            return;
        }

        String mode = args[0];
        String configFile = args[1];
        String eventsFile = args[2];

        try {
            // reads and validate the configuration before starting threads
            Config config = Config.load(configFile);

            // chooses which queue version to use
            JobQueueInterface queue;

            if (mode.equals("cv")) {
                queue = new JobQueue(config.capacity);
            } else if (mode.equals("sem")) {
                queue = new SemaphoreJobQueue(config.capacity);
            } else {
                System.out.println("Mode must be cv or sem.");
                return;
            }

            List<Thread> consumerThreads = new ArrayList<>();
            List<Thread> producerThreads = new ArrayList<>();

            // creates all consumer threads
            for (int i = 0; i < config.consumers; i++) {
                Consumer consumer = new Consumer(queue, i, config.delay_ms);
                Thread thread = new Thread(consumer, "C" + i);
                consumerThreads.add(thread);
            }

            // creates all producer threads
            for (int i = 0; i < config.producers; i++) {
                Producer producer = new Producer(
                        queue, i, config.jobs, config.producers, config.seed);

                Thread thread = new Thread(producer, "P" + i);
                producerThreads.add(thread);
            }

            // starts timing before the workers start
            long startTime = System.currentTimeMillis();

            // this starts all consumers
            for (Thread thread : consumerThreads) {
                thread.start();
            }

            // this starts all producers
            for (Thread thread : producerThreads) {
                thread.start();
            }

            // waits for every producer to finish
            for (Thread thread : producerThreads) {
                thread.join();
            }

            // inserts one STOP job for each consumer
            for (int i = 1; i <= config.consumers; i++) {
                queue.put(Job.createStop(i), "MAIN");
            }

            // waits for every consumer to finish
            for (Thread thread : consumerThreads) {
                thread.join();
            }

            // calculaitng total elapsed time
            long elapsedTime = System.currentTimeMillis() - startTime;

            // prepares the event CSV file
            Path eventsPath = Path.of(eventsFile);
            Path parent = eventsPath.getParent();

            if (parent != null) {
                Files.createDirectories(parent);
            }

            List<String> eventLines = new ArrayList<>();
            eventLines.add("seq,actor,event,job_id,occupancy,result");
            eventLines.addAll(queue.getEvents());

            Files.write(eventsPath, eventLines);

            // preparing the summary file
            Path summaryPath;

            if (parent == null) {
                summaryPath = Path.of("summary.txt");
            } else {
                summaryPath = parent.resolve("summary.txt");
            }

            String summary =
                    "jobs=" + config.jobs + "\n" +
                    "produced=" + queue.getProduced() + "\n" +
                    "dequeued=" + queue.getDequeued() + "\n" +
                    "completed=" + queue.getCompleted() + "\n" +
                    "result_sum=" + queue.getResultSum() + "\n" +
                    "max_occupancy=" + queue.getMaxOccupancy() + "\n" +
                    "elapsed_ms=" + elapsedTime + "\n";

            Files.writeString(summaryPath, summary);

            // displays the results
            if (mode.equals("cv")) {
                System.out.println("Condition Variable mode finished.");
            } else {
                System.out.println("Semaphore mode finished.");
            }

            System.out.println(summary);
            System.out.println("Events saved to: " + eventsPath);

        } catch (Exception e) {
            System.out.println("Error: " + e.getMessage());
        }
    }
}
