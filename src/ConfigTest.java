public class ConfigTest {

    public static void main(String[] args) {

        try {
            // reads the public configuration file
            Config config = Config.load("config/public.txt");

            // displays the values that were read
            System.out.println("Configuration loaded successfully!");
            System.out.println("Seed: " + config.seed);
            System.out.println("Jobs: " + config.jobs);
            System.out.println("Producers: " + config.producers);
            System.out.println("Consumers: " + config.consumers);
            System.out.println("Capacity: " + config.capacity);
            System.out.println("Delay: " + config.delay_ms);

        } catch (Exception e) {
            System.out.println("Configuration error: " + e.getMessage());
        }
    }
}
