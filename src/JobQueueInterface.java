import java.util.List;

// this decribes the methods both queue versions must have
public interface JobQueueInterface {

    void put(Job job, String actor) throws InterruptedException;

    Job take(String actor) throws InterruptedException;

    void complete(Job job, String actor);

    List<String> getEvents();

    int getProduced();

    int getDequeued();

    int getCompleted();

    int getResultSum();

    int getMaxOccupancy();
}