public class Job {

    // stores job information
    public final String id;
    public final int payload;
    public final int units;
    public final int result;
    public final boolean stop;

    // creates a job
    public Job(String id, int payload, int units,
               int result, boolean stop) {

        this.id = id;
        this.payload = payload;
        this.units = units;
        this.result = result;
        this.stop = stop;
    }

    // calculates information for a real job
    public static Job createJob(int id, int seed) {

        int payload = (37 * id + 11 * seed) % 1000;

        int units = 1 + ((id + seed) % 5);

        int result = payload * units + id;

        return new Job(
            String.valueOf(id),
            payload,
            units,
            result,
            false
        );
    }

    // creates a STOP record
    public static Job createStop(int id) {

        return new Job(
            "STOP" + id,
            0,
            0,
            0,
            true
        );
    }
}
