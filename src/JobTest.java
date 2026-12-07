public class JobTest {

    public static void main(String[] args) {

        int seed = 7;

        // tests the calculations for jobs 1 through 6
        for (int i = 1; i <= 6; i++) {

            Job job = Job.createJob(i, seed);

            System.out.println(
                "Job " + job.id
                + " | Payload: " + job.payload
                + " | Units: " + job.units
                + " | Result: " + job.result
            );
        }
    }
}
