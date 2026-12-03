package dev.suvera.keycloak.scim2.storage.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.Test;

public class ScimSyncRunnerTests {
    private final List<String> executed = new ArrayList<>();
    private final List<String> failed = new ArrayList<>();

    @Test
    public void failedJobDoesNotStopTheOtherJobs() {
        boolean completed = run(List.of("job-1", "job-2", "job-3"), Set.of("job-2"), null);

        assertTrue(completed);
        assertEquals(List.of("job-1", "job-2", "job-3"), executed);
        assertEquals(List.of("job-2"), failed);
    }

    @Test
    public void jobsAfterARunOfFailedJobsStillRun() {
        // More failed jobs in a row than one batch of the earlier version held: the jobs after them still run.
        List<String> jobIds = new ArrayList<>();
        for (int i = 0; i < 1500; i++) {
            jobIds.add("job-" + i);
        }
        Set<String> failing = Set.copyOf(jobIds.subList(0, 1200));

        boolean completed = run(jobIds, failing, null);

        assertTrue(completed);
        assertEquals("each job runs once", jobIds, executed);
        assertEquals(1200, failed.size());
    }

    @Test
    public void rateLimitStopsTheRun() {
        boolean completed = run(List.of("job-1", "job-2", "job-3"), Set.of(), "job-2");

        assertFalse(completed);
        assertEquals(List.of("job-1", "job-2"), executed);
        assertTrue(failed.isEmpty());
    }

    /** {@code failing} jobs throw, as a failed transaction does; {@code rateLimited} is rate limited. */
    private boolean run(List<String> jobIds, Set<String> failing, String rateLimited) {
        return ScimSyncRunner.runPendingJobs(
            jobIds,
            jobId -> {
                executed.add(jobId);
                if (failing.contains(jobId)) {
                    throw new IllegalStateException("Transaction of " + jobId + " failed");
                }
                return !jobId.equals(rateLimited);
            },
            (jobId, e) -> failed.add(jobId));
    }
}
