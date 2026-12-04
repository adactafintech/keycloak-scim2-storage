package dev.suvera.keycloak.scim2.storage.storage;

import org.jboss.logging.Logger;
import org.keycloak.connections.jpa.JpaConnectionProvider;
import org.keycloak.models.KeycloakSession;

import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;
import jakarta.persistence.EntityManager;
import jakarta.persistence.TypedQuery;

import java.util.LinkedHashMap;
import java.util.Map;

public class ScimSyncJobQueueManager {
    private static final Logger log = Logger.getLogger(ScimSyncJob.class);
    
    private EntityManager em;

    public ScimSyncJobQueueManager(KeycloakSession session) {
        em = session.getProvider(JpaConnectionProvider.class).getEntityManager();
    }

    public ScimSyncJobQueue enqueueJob(ScimSyncJobQueue job) {
        return enqueueJob(job, false);
    }

    public ScimSyncJobQueue enqueueJobAndResetProcessed(ScimSyncJobQueue job) {
        return enqueueJob(job, true);
    }
    public ScimSyncJobQueue findJob(String id) {
        return em.find(ScimSyncJobQueue.class, id);
    }

    public void dequeueJob(ScimSyncJobQueue job) {
        ScimSyncJobQueue existingJob = em.find(ScimSyncJobQueue.class, job.getId());
        if (existingJob == null) {
            log.warnf("Job %s with action %s cannot be removed as it does not exist", job.getId(), job.getAction());
            return;
        }
        log.debugf("Removing job %s with action %s", job.getId(), job.getAction());
        em.remove(existingJob);
    }

    public void increaseRetry(ScimSyncJobQueue job) {
        // Not merge(): the change to a detached job would not be saved, and merge() would insert a removed job again.
        ScimSyncJobQueue existingJob = em.find(ScimSyncJobQueue.class, job.getId());
        if (existingJob == null) {
            log.debugf("Job %s with action %s is no longer in the queue, no retry to count", job.getId(), job.getAction());
            return;
        }

        existingJob.setProcessed(existingJob.getProcessed() + 1);

        log.debugf("Increased retry count for job %s with action %s", job.getId(), job.getAction());
    }

    private ScimSyncJobQueue enqueueJob(ScimSyncJobQueue job, boolean resetProcessed) {
        ScimSyncJobQueue existingJob = findDuplicate(job);

        if (existingJob != null) {
            log.debugf("Job %s with action %s already exists", job.getId(), job.getAction());
            if (resetProcessed) {
                existingJob.setProcessed(0);
                em.persist(existingJob);
            }
            return existingJob;
        }
        
        log.debugf("Persisting job %s with action %s", job.getId(), job.getAction());
        em.persist(job);
        return job;
    }

    /**
     * A duplicate has the same action for the same user, group and role; a join of another user to the same group
     * is not one. A null field is matched with "is null" rather than "(f = :p or (f is null and :p is null))",
     * so that the database can use the index on USER_ID, GROUP_ID and ACTION.
     */
    private ScimSyncJobQueue findDuplicate(ScimSyncJobQueue job) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("userId", job.getUserId());
        fields.put("groupId", job.getGroupId());
        fields.put("action", job.getAction());
        fields.put("roleId", job.getRoleId());

        StringBuilder jpql = new StringBuilder("select u from ScimSyncJobQueue u where 1 = 1");
        fields.forEach((name, value) -> jpql.append(" and u.").append(name)
                .append(value == null ? " is null" : " = :" + name));

        TypedQuery<ScimSyncJobQueue> query = em.createQuery(jpql.toString(), ScimSyncJobQueue.class);
        fields.forEach((name, value) -> {
            if (value != null) {
                query.setParameter(name, value);
            }
        });

        return query.setMaxResults(1).getResultList().stream().findFirst().orElse(null);
    }
}
