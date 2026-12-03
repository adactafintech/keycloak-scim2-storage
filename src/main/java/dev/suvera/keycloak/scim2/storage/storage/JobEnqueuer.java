package dev.suvera.keycloak.scim2.storage.storage;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import org.jboss.logging.Logger;
import org.jboss.logging.MDC;
import org.keycloak.models.AbstractKeycloakTransaction;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.RealmModel;
import org.keycloak.models.UserModel;
import org.keycloak.models.utils.KeycloakModelUtils;
import org.keycloak.storage.user.SynchronizationResult;
import org.keycloak.timer.TimerProvider;

import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;

public class JobEnqueuer {
    private static final Logger log = Logger.getLogger(JobEnqueuer.class);
    private KeycloakSession session;
    private TimerProvider timer;
    private ScimSyncJobQueueManager queueManager;

    private static final String MDC_REALM_KEY = "kc.realmName";

    public JobEnqueuer(KeycloakSession session) {
        this.session = session;
        queueManager = ScimSyncJobQueueManagerFactory.create(session);
        timer = session.getProvider(TimerProvider.class);
    }

    public void enqueueUserCreateJob(String realmId, String userId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.CREATE_USER);
        entity.setUserId(userId);

        run(entity);

        log.infof("User with id %s scheduled to be added or updated.", userId);
    }

    public void enqueueExternalUserCreateJob(String realmId, String userId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.CREATE_USER_EXTERNAL);
        entity.setUserId(userId);

        queueManager.enqueueJobAndResetProcessed(entity);

        log.infof("External user with id %s scheduled to be added or updated.", userId);
    }

    public void enqueueUserCreateJobByUsername(String realmId, String username) {
        session.getContext().setRealm(session.realms().getRealm(realmId));
        RealmModel realmModel = session.realms().getRealm(realmId);
        UserModel userModel = session.users().getUserByUsername(realmModel, username);

        if (userModel == null) {
            log.infof("Cannot find user with username %s", username);
            return;
        }

        ScimSyncJobQueue entity = createJobQueue(realmModel.getId());
        entity.setAction(ScimSyncJob.CREATE_USER);
        entity.setComponentId(userModel.getFederationLink());
        entity.setUserId(userModel.getId());

        run(entity);
        log.infof("User with id %s and username %s scheduled to be added or updated.", userModel.getId(), username);
    }

    public void enqueueUserCreateJob(String realmId, String componentId, String userId) {
        ScimSyncJobQueue entity = createUserJobQueue(realmId, componentId, userId);

        run(entity);

        log.infof("User with id %s scheduled to be added.", userId);
    }

    public void enqueueUserDeleteJob(String realmId, String componentId, String userId, String externalId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.DELETE_USER);
        entity.setComponentId(componentId);
        entity.setUserId(userId);
        entity.setExternalId(externalId);

        run(entity);

        log.infof("User with id %s scheduled to be deleted.", userId);
    }

    public void enqueueGroupCreateJob(String realmId, String groupId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.CREATE_GROUP);
        entity.setGroupId(groupId);

        run(entity);

        log.infof("Group with id %s scheduled to be added.", groupId);
    }

    public void enqueueGroupUpdateJob(String realmId, String groupId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.UPDATE_GROUP);
        entity.setGroupId(groupId);

        run(entity);

        log.infof("Group with id %s scheduled to be added.", groupId);
    }

    public void enqueueGroupDeleteJob(String realmId, String groupId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.DELETE_GROUP);
        entity.setGroupId(groupId);

        run(entity);

        log.infof("Group with id %s scheduled to be deleted.", groupId);
    }

    public void enqueueGroupJoinJob(String realmId, String groupId, String userId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.JOIN_GROUP);
        entity.setGroupId(groupId);
        entity.setUserId(userId);
        
        run(entity);

        log.infof("User with id %s scheduled to join group with id %s.", userId, groupId);
    }

    public void enqueueGroupLeaveJob(String realmId, String groupId, String userId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.LEAVE_GROUP);
        entity.setGroupId(groupId);
        entity.setUserId(userId);

        run(entity);

        log.infof("User with id %s scheduled to leave group with id %s.", userId, groupId);
    }

    public void enqueueGroupAssignRoleJob(String realmId, String groupId, String roleId, String roleName) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.ADD_ROLE_TO_GROUP);
        entity.setGroupId(groupId);
        entity.setRoleId(roleId);
        entity.setRoleName(roleName);
        
        run(entity);

        log.infof("Role with id %s scheduled to be assigned to group with id %s.", roleId, groupId);
    }

    public void enqueueGroupUnassignRoleJob(String realmId, String groupId, String roleId, String roleName) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.REMOVE_ROLE_FROM_GROUP);
        entity.setGroupId(groupId);
        entity.setRoleId(roleId);
        entity.setRoleName(roleName);

        run(entity);

        log.infof("Role with id %s scheduled to be unassigned from group with id %s.", roleId, groupId);
    }

    public void enqueueUserAssignRoleJob(String realmId, String userId, String roleId, String roleName) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.ADD_ROLE_TO_USER);
        entity.setUserId(userId);
        entity.setRoleId(roleId);
        entity.setRoleName(roleName);
        
        run(entity);

        log.infof("Role with id %s scheduled to be assigned to user with id %s.", roleId, userId);
    }

    public void enqueueUserUnassignRoleJob(String realmId, String userId, String roleId, String roleName) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.REMOVE_ROLE_FROM_USER);
        entity.setUserId(userId);
        entity.setRoleId(roleId);
        entity.setRoleName(roleName);

        run(entity);

        log.infof("Role with id %s scheduled to be unassigned from user with id %s.", roleId, userId);
    }

    private ScimSyncJobQueue createJobQueue(String realmId) {
        MDC.put(MDC_REALM_KEY, resolveRealmName(realmId));
        
        ScimSyncJobQueue entity = new ScimSyncJobQueue();
        entity.setId(KeycloakModelUtils.generateId());
        entity.setRealmId(realmId);
        entity.setProcessed(0);

        return entity;
    }

    private ScimSyncJobQueue createUserJobQueue(String realmId, String componentId, String userId) {
        ScimSyncJobQueue entity = createJobQueue(realmId);
        entity.setAction(ScimSyncJob.CREATE_USER);
        entity.setComponentId(componentId);
        entity.setUserId(userId);
        
        return entity;
    }

    private void run(ScimSyncJobQueue job) {
        // Validates the job before it is saved, so a job without a user or group never reaches the queue.
        String taskName = generateJobId(job);
        // An equal job that is already in the queue is the one to send, not the new one.
        String jobId = queueManager.enqueueJobAndResetProcessed(job).getId();
        String realmName = resolveRealmName(job.getRealmId());

        // Before the commit, the task can't see the job yet and would save it a second time under the same id.
        session.getTransactionManager().enlistAfterCompletion(new AbstractKeycloakTransaction() {
            @Override
            protected void commitImpl() {
                scheduleJob(taskName, jobId, realmName);
            }

            @Override
            protected void rollbackImpl() {
                // The job was not saved, so there is nothing to send.
            }
        });
    }

    private void scheduleJob(String taskName, String jobId, String realmName) {
        timer.scheduleTask(s -> {
            timer.cancelTask(taskName);
            MDC.clear();
            if (realmName != null) {
                MDC.put(MDC_REALM_KEY, realmName);
            }
            try {
                new ScimSyncJob(s).executeQueued(jobId, new SynchronizationResult());
            } finally {
                MDC.remove(MDC_REALM_KEY);
            }
        }, 500, taskName);
    }

    private String generateJobId(ScimSyncJobQueue job) {
        if (job.getUserId() == null && job.getGroupId() == null) {
            throw new IllegalArgumentException("Cannot run the job, neither userId or groupId is available.");
        }

        String userId = job.getUserId() != null ? job.getUserId() : "null";
        String groupId = job.getGroupId() != null ? job.getGroupId() : "null";
        String roleId = job.getRoleId() != null ? job.getRoleId() : "null";

        // With the action, a leave job doesn't replace the pending timer task of a join job, and so on.
        String raw = job.getAction() + ":" + userId + ":" + groupId + ":" + roleId;
        UUID uuid = UUID.nameUUIDFromBytes(raw.getBytes(StandardCharsets.UTF_8));
        return uuid.toString();
    }

    private String resolveRealmName(String realmId) {
        RealmModel realm = session.realms().getRealm(realmId);
        return realm != null ? realm.getName() : realmId;
    }
}
