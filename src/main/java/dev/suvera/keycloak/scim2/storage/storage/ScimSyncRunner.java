package dev.suvera.keycloak.scim2.storage.storage;

import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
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

        boolean completed = runPendingJobs(() -> fetchJobs(realmId), job -> executeJob(job, result), (job, e) -> {
            log.warnf(e, "SCIM sync job %s with action %s failed. It stays in the queue for the next "
                    + "\"Synchronize changed users\" run.", job.getId(), job.getAction());
            result.increaseFailed();
            increaseRetry(job);
        });

        if (!completed) {
            log.warn("The SCIM server rate limits the requests. The pending jobs stay in the queue "
                    + "for the next \"Synchronize changed users\" run.");
        }
        return result;
    }

    /**
     * Runs the pending jobs batch by batch, each through {@code execute}. A job whose transaction fails goes to
     * {@code onFailure} and is skipped for the rest of the run, so that it neither stops the other jobs nor makes
     * the run fetch it forever.
     *
     * @return {@code false} when {@code execute} reports a rate limit: the job stays pending, so fetching again
     *         would loop until the rate limit ends
     */
    static boolean runPendingJobs(Supplier<List<ScimSyncJobQueue>> fetch, Predicate<ScimSyncJobQueue> execute,
            BiConsumer<ScimSyncJobQueue, RuntimeException> onFailure) {
        Set<String> failedJobIds = new HashSet<>();

        while (true) {
            List<ScimSyncJobQueue> jobs = fetch.get().stream()
                    .filter(job -> !failedJobIds.contains(job.getId()))
                    .collect(Collectors.toList());
            if (jobs.isEmpty()) {
                return true;
            }

            for (ScimSyncJobQueue job : jobs) {
                try {
                    if (!execute.test(job)) {
                        return false;
                    }
                } catch (RuntimeException e) {
                    failedJobIds.add(job.getId());
                    onFailure.accept(job, e);
                }
            }
        }
    }

    private List<ScimSyncJobQueue> fetchJobs(String realmId) {
        List<ScimSyncJobQueue> jobs = new ArrayList<>();
        KeycloakModelUtils.runJobInTransaction(sessionFactory, kcSession -> {
            EntityManager em = kcSession.getProvider(JpaConnectionProvider.class).getEntityManager();
            log.infof("Fetching new batch of pending jobs...");
            em.createNamedQuery("getPendingJobs", ScimSyncJobQueue.class)
                .setParameter("realmId", realmId)
                .setMaxResults(1000)
                .getResultStream()
                .forEach(jobs::add);
        });
        return jobs;
    }

    /** In a transaction of its own: the transaction of the failed job is rolled back. */
    private void increaseRetry(ScimSyncJobQueue job) {
        try {
            KeycloakModelUtils.runJobInTransaction(sessionFactory,
                    kcSession -> ScimSyncJobQueueManagerFactory.create(kcSession).increaseRetry(job));
        } catch (RuntimeException e) {
            log.warnf(e, "Could not increase the retry count of SCIM sync job %s.", job.getId());
        }
    }

    private boolean executeJob(ScimSyncJobQueue job, SynchronizationResult result) {
        return KeycloakModelUtils.runJobInTransactionWithResult(sessionFactory,
                kcSession -> new ScimSyncJob(kcSession).executeQueued(job.getId(), result));
    }
}
