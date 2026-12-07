import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class Config {

    // these are the six settings from the configuration file
    public final int seed;
    public final int jobs;
    public final int producers;
    public final int consumers;
    public final int capacity;
    public final int delay_ms;

    // storess the configuration values
    public Config(int seed, int jobs, int producers, int consumers,
                  int capacity, int delay_ms) {
        this.seed = seed;
        this.jobs = jobs;
        this.producers = producers;
        this.consumers = consumers;
        this.capacity = capacity;
        this.delay_ms = delay_ms;
    }

    // reads and checks the configuration file
    public static Config load(String fileName) throws IOException {

        Map<String, Integer> values = new HashMap<>();

        // the only six allowed configuration keys
        Set<String> allowedKeys = Set.of(
            "seed", "jobs", "producers",
            "consumers", "capacity", "delay_ms"
        );

        // reads the file one line at a time
        int lineNumber = 0;

        for (String line : Files.readAllLines(Path.of(fileName))) {
            lineNumber++;

            line = line.trim();

            // ignores blank lines and comment lines
            if (line.isEmpty() || line.startsWith("#")) {
                continue;
            }

            // each setting must have a key and a value
            String[] parts = line.split("=", -1);

            if (parts.length != 2) {
                throw new IllegalArgumentException(
                    "Line " + lineNumber + ": use key=value format."
                );
            }

            String key = parts[0].trim();
            String valueText = parts[1].trim();

            // rejects keys that are not allowed
            if (!allowedKeys.contains(key)) {
                throw new IllegalArgumentException(
                    "Unknown configuration key: " + key
                );
            }

            // rejects a key if it has already appeared
            if (values.containsKey(key)) {
                throw new IllegalArgumentException(
                    "Duplicate configuration key: " + key
                );
            }

            // makes sure the value is an integer
            int value;

            try {
                value = Integer.parseInt(valueText);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(
                    "Invalid number for " + key + ": " + valueText
                );
            }

            values.put(key, value);
        }

        // checks that all six required keys were included
        for (String key : allowedKeys) {
            if (!values.containsKey(key)) {
                throw new IllegalArgumentException(
                    "Missing configuration key: " + key
                );
            }
        }

        // checks the permitted ranges
        checkRange("seed", values.get("seed"), 0, 9999);
        checkRange("jobs", values.get("jobs"), 0, 10000);
        checkRange("producers", values.get("producers"), 1, 8);
        checkRange("consumers", values.get("consumers"), 1, 8);
        checkRange("capacity", values.get("capacity"), 1, 64);
        checkRange("delay_ms", values.get("delay_ms"), 0, 10);

        // returns the validated configuration
        return new Config(
            values.get("seed"),
            values.get("jobs"),
            values.get("producers"),
            values.get("consumers"),
            values.get("capacity"),
            values.get("delay_ms")
        );
    }

    // checks whether a number is inside its permitted range
    private static void checkRange(String key, int value,
                                   int minimum, int maximum) {
        if (value < minimum || value > maximum) {
            throw new IllegalArgumentException(
                key + " must be between " + minimum + " and " + maximum
            );
        }
    }
}
