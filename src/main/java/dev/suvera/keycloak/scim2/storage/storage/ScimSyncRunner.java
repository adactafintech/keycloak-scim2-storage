package dev.suvera.keycloak.scim2.storage.storage;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import jakarta.persistence.EntityManager;

import org.jboss.logging.Logger;
import org.keycloak.component.ComponentModel;
import org.keycloak.connections.jpa.JpaConnectionProvider;
import org.keycloak.models.KeycloakSessionFactory;
import org.keycloak.models.RealmModel;
import org.keycloak.models.UserModel;
import org.keycloak.models.utils.KeycloakModelUtils;
import org.keycloak.storage.user.SynchronizationResult;

import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;

public class ScimSyncRunner {
    private static final Logger log = Logger.getLogger(ScimSyncRunner.class);
    private KeycloakSessionFactory sessionFactory;
    private ComponentModel model;
    // Set when the SCIM server still rate limits after the wait: the rest of a full sync only goes to the queue.
    private boolean rateLimited;
    private int queuedUsers;

    public ScimSyncRunner(KeycloakSessionFactory sessionFactory, ComponentModel model) {
        this.sessionFactory = sessionFactory;
        this.model = model;
    }

    public SynchronizationResult syncAll(String realmId) {
        log.infof("Starting synchronization of all users for realm: %s", realmId);

        SynchronizationResult result = new SynchronizationResult();

        List<String> ldapComponentModels = ComponentModelUtils
                .getLDAPComponentsWithScimEventsEnabled(sessionFactory, realmId)
                .collect(Collectors.toList());

        int batchNumber = 0;
        List<UserModel> users;
        do {
            log.infof("Fetching batch %d of users...", batchNumber);
            users = getBatchOfUsers(realmId, ldapComponentModels, 1000, batchNumber);
            log.infof("Fetched %d users in batch %d.", users.size(), batchNumber);

            users.forEach(user -> executeSyncUserJob(user, realmId, result));
            log.infof("Executed synchronization of users for batch %d.", batchNumber);

            batchNumber++;
        } while (!users.isEmpty());

        if (rateLimited) {
            log.warnf("The SCIM server rate limits the requests. %d users stay in the queue for the next "
                    + "\"Synchronize changed users\" run.", queuedUsers);
        }
        log.infof("Completed synchronization of all users for realm: %s", realmId);
        return result;
    }

    public SynchronizationResult syncSince(Date lastSync, String realmId) {
        log.infof("Starting syncing pending jobs of realm %s.", realmId);
        SynchronizationResult result = callSyncJobs(realmId);
        log.infof("Syncing pending jobs of realm %s completed.", realmId);
        return result;
    }

    private List<UserModel> getBatchOfUsers(String realmId, List<String> ldapComponentModels, int batchSize,
            int batchNumber) {
        List<UserModel> users = new ArrayList<>();
        KeycloakModelUtils.runJobInTransaction(sessionFactory, kcSession -> {
            RealmModel realm = kcSession.realms().getRealm(realmId);
            kcSession.getContext().setRealm(realm);
            kcSession.users()
                    .searchForUserStream(realm, Map.of(UserModel.ENABLED, "true"))
                    .sorted((u1, u2) -> u1.getId().compareTo(u2.getId()))
                    .filter(u -> u.getFederationLink() != null
                            && (u.getFederationLink().equals(model.getId()))
                            || ldapComponentModels.stream().anyMatch(l -> l.equals(u.getFederationLink())))
                    .skip(batchSize * batchNumber)
                    .limit(batchSize)
                    .forEach(users::add);
        });
        return users;
    }

    private void executeSyncUserJob(UserModel user, String realmId, SynchronizationResult result) {
        KeycloakModelUtils.runJobInTransaction(sessionFactory, jobSession -> {
            ScimSyncJobQueue job = new ScimSyncJobQueue();

            String action = ScimSyncJob.CREATE_USER;
            if (!user.getFederationLink().equals(model.getId())) {
                action = ScimSyncJob.CREATE_USER_EXTERNAL;
            }

            job.setAction(action);
            job.setId(KeycloakModelUtils.generateId());
            job.setRealmId(realmId);
            job.setComponentId(model.getId());
            job.setUserId(user.getId());

            if (rateLimited) {
                ScimSyncJobQueueManagerFactory.create(jobSession).enqueueJob(job);
                queuedUsers++;
            } else if (!new ScimSyncJob(jobSession).execute(job, result)) {
                rateLimited = true;
                queuedUsers++;
            }
        });
    }

    private SynchronizationResult callSyncJobs(String realmId) {
        SynchronizationResult result = new SynchronizationResult();

        boolean completed = runPendingJobs(fetchPendingJobIds(realmId), jobId -> executeJob(jobId, result),
                (jobId, e) -> {
                    log.warnf(e, "SCIM sync job %s failed. It stays in the queue for the next "
                            + "\"Synchronize changed users\" run.", jobId);
                    result.increaseFailed();
                    increaseRetry(jobId);
                });

        if (!completed) {
            log.warn("The SCIM server rate limits the requests. The pending jobs stay in the queue "
                    + "for the next \"Synchronize changed users\" run.");
        }
        return result;
    }

    /**
     * Runs each pending job once, in the order of {@code jobIds}. A job whose transaction fails goes to
     * {@code onFailure}, and the run goes on with the next job.
     *
     * <p>The run works through the ids it fetched at the start, rather than fetching batches until the queue is
     * empty: a job that fails stays pending, so fetching again would return it again. Paging after the last job
     * instead would compare CREATED_ON, which SQL Server stores as DATETIME, with a bound parameter, and that isn't
     * exact. Jobs added during the run wait for the next run, or for their own scheduled task.
     *
     * @return {@code false} when {@code execute} reports a rate limit; the job and the ones after it stay pending
     */
    static boolean runPendingJobs(List<String> jobIds, Predicate<String> execute,
            BiConsumer<String, RuntimeException> onFailure) {
        for (String jobId : jobIds) {
            try {
                if (!execute.test(jobId)) {
                    return false;
                }
            } catch (RuntimeException e) {
                onFailure.accept(jobId, e);
            }
        }
        return true;
    }

    private List<String> fetchPendingJobIds(String realmId) {
        List<String> jobIds = new ArrayList<>();
        KeycloakModelUtils.runJobInTransaction(sessionFactory, kcSession -> {
            EntityManager em = kcSession.getProvider(JpaConnectionProvider.class).getEntityManager();
            em.createNamedQuery("getPendingJobs", String.class)
                .setParameter("realmId", realmId)
                .getResultStream()
                .forEach(jobIds::add);
        });
        log.infof("Found %d pending jobs in realm %s.", jobIds.size(), realmId);
        return jobIds;
    }

    /** In a transaction of its own: the transaction of the failed job is rolled back. */
    private void increaseRetry(String jobId) {
        try {
            KeycloakModelUtils.runJobInTransaction(sessionFactory, kcSession -> {
                ScimSyncJobQueueManager queueManager = ScimSyncJobQueueManagerFactory.create(kcSession);
                ScimSyncJobQueue job = queueManager.findJob(jobId);
                if (job != null) {
                    queueManager.increaseRetry(job);
                }
            });
        } catch (RuntimeException e) {
            log.warnf(e, "Could not increase the retry count of SCIM sync job %s.", jobId);
        }
    }

    private boolean executeJob(String jobId, SynchronizationResult result) {
        return KeycloakModelUtils.runJobInTransactionWithResult(sessionFactory,
                kcSession -> new ScimSyncJob(kcSession).executeQueued(jobId, result));
    }
}
