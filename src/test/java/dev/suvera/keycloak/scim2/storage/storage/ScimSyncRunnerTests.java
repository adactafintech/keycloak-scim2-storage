package dev.suvera.keycloak.scim2.storage.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Test;

import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;

public class ScimSyncRunnerTests {
    /** The pending jobs by id; a job that runs without an exception leaves the queue. */
    private final Map<String, ScimSyncJobQueue> queue = new LinkedHashMap<>();
    private final List<String> executed = new ArrayList<>();
    private final List<String> failed = new ArrayList<>();

    @Test
    public void failedJobDoesNotStopTheOtherJobs() {
        enqueue("job-1", "job-2", "job-3");

        boolean completed = run(2, "job-2", null);

        assertTrue(completed);
        assertEquals(List.of("job-1", "job-2", "job-3"), executed);
        // The failed job stays pending, but is not fetched and run again in the same run.
        assertEquals(List.of("job-2"), failed);
        assertEquals(List.of("job-2"), new ArrayList<>(queue.keySet()));
    }

    @Test
    public void rateLimitStopsTheRun() {
        enqueue("job-1", "job-2", "job-3");

        boolean completed = run(1000, null, "job-2");

        assertFalse(completed);
        assertEquals(List.of("job-1", "job-2"), executed);
        assertEquals(List.of("job-2", "job-3"), new ArrayList<>(queue.keySet()));
    }

    /** Runs the queue in batches of {@code batchSize}; {@code failing} throws, {@code rateLimited} is rate limited. */
    private boolean run(int batchSize, String failing, String rateLimited) {
        return ScimSyncRunner.runPendingJobs(
            () -> queue.values().stream().limit(batchSize).collect(Collectors.toList()),
            job -> {
                executed.add(job.getId());
                if (job.getId().equals(failing)) {
                    throw new IllegalStateException("Transaction of " + failing + " failed");
                }
                if (job.getId().equals(rateLimited)) {
                    return false;
                }
                queue.remove(job.getId());
                return true;
            },
            (job, e) -> failed.add(job.getId()));
    }

    private void enqueue(String... ids) {
        for (String id : ids) {
            ScimSyncJobQueue job = new ScimSyncJobQueue();
            job.setId(id);
            queue.put(id, job);
        }
    }
}
