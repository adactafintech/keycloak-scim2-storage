package dev.suvera.keycloak.scim2.storage.storage;

import java.util.List;
import java.util.stream.Collectors;

import org.jboss.logging.Logger;
import org.keycloak.component.ComponentModel;
import org.keycloak.models.GroupModel;
import org.keycloak.models.RoleModel;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.RealmModel;
import org.keycloak.models.UserModel;
import org.keycloak.models.jpa.entities.ComponentEntity;
import org.keycloak.storage.user.SynchronizationResult;

import dev.suvera.keycloak.scim2.storage.ex.SyncException;
import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;
import dev.suvera.scim2.schema.ex.ScimException;
import dev.suvera.scim2.schema.ex.ScimRateLimitedException;

/**
 * author: suvera
 * date: 10/15/2020 7:47 PM
 */
public class ScimSyncJob {
    public static final String CREATE_USER = "userCreate";
    public static final String CREATE_USER_EXTERNAL = "userCreateExternal";
    public static final String DELETE_USER = "userDelete";
    public static final String CREATE_GROUP = "groupCreate";
    public static final String UPDATE_GROUP = "groupUpdate";
    public static final String DELETE_GROUP = "groupDelete";
    public static final String JOIN_GROUP = "groupJoin";
    public static final String LEAVE_GROUP = "groupLeave";
    public static final String ADD_ROLE_TO_GROUP = "groupRoleAdd";
    public static final String REMOVE_ROLE_FROM_GROUP = "groupRoleRemove";
    public static final String ADD_ROLE_TO_USER = "userRoleAdd";
    public static final String REMOVE_ROLE_FROM_USER = "userRoleRemove";

    private static final Logger log = Logger.getLogger(ScimSyncJob.class);
    private KeycloakSession session;
    private JobEnqueuer enquerer;
    private ScimSyncJobQueueManager queueManager;

    public ScimSyncJob(KeycloakSession session) {
        this.session = session;
        enquerer = JobEnqueuerFactory.create(session);
        queueManager = ScimSyncJobQueueManagerFactory.create(session);
    }

    public boolean execute(ScimSyncJobQueue job) {
        return execute(job, null);
    }

    public boolean execute(ScimSyncJobQueue job, SynchronizationResult result) {
        ScimSyncJobModel jobModel = new ScimSyncJobModel(job);
        return execute(jobModel, result);
    }

    /**
     * @return {@code false} when the SCIM server still rate limits the requests: the job stays in the queue without
     *         using up a retry, and the caller should stop sending further jobs in this run
     */
    public boolean execute(ScimSyncJobModel jobModel, SynchronizationResult result) {
        jobModel.setJob(queueManager.enqueueJob(jobModel.getJob()));
        return run(jobModel, result);
    }

    /**
     * Runs a job that is in the queue already. A job that is gone was sent by another run: it is skipped, and not
     * saved and sent again.
     *
     * @return {@code false} when the SCIM server still rate limits the requests, as {@link #execute}
     */
    public boolean executeQueued(String jobId, SynchronizationResult result) {
        ScimSyncJobQueue job = queueManager.findJob(jobId);
        if (job == null) {
            log.debugf("Skipping SCIM sync job %s, it is no longer in the queue.", jobId);
            return true;
        }
        return run(new ScimSyncJobModel(job), result);
    }

    private boolean run(ScimSyncJobModel jobModel, SynchronizationResult result) {
        ScimSyncJobQueue job = jobModel.getJob();
        jobModel.getMissingKeycloakModelsFromSession(session);

        if (jobModel.getRealm() == null) {
            log.infof("Dropping SCIM sync job %s with action %s, realm %s no longer exists.",
                job.getId(), job.getAction(), job.getRealmId());
            queueManager.dequeueJob(job);
            return true;
        }

        if (isProvisioningDisabled(jobModel)) {
            log.infof("Skipping SCIM sync job %s with action %s, the %s provider is disabled.",
                job.getId(), job.getAction(), SkssStorageProviderFactory.PROVIDER_ID);
            queueManager.dequeueJob(job);
            return true;
        }

        try {
            log.infof("Executing SCIM sync job %s with action %s", job.getId(), job.getAction());
            executeJob(jobModel, result);
            queueManager.dequeueJob(job);
        } catch (ScimRateLimitedException e) {
            log.warnf("SCIM sync job %s with action %s stays in the queue for the next synchronization. %s",
                job.getId(), job.getAction(), e.getMessage());
            return false;
        } catch (ScimException e) {
            queueManager.increaseRetry(job);
            log.error(e.getMessage(), e);
            if (result != null) {
                result.increaseFailed();
            }
        } catch (SyncException e) {
            queueManager.dequeueJob(job);
            log.info(e.getMessage(), e);
        } catch (Exception e) {
            queueManager.dequeueJob(job);
            log.info(e.getMessage(), e);
        }
        return true;
    }

    private boolean isProvisioningDisabled(ScimSyncJobModel jobModel) {
        // The job's own component is the user's federation link, which for users synced through
        // an LDAP provider is the LDAP component and says nothing about SCIM.
        ComponentModel component = jobModel.getComponent();
        if (component != null && SkssStorageProviderFactory.PROVIDER_ID.equals(component.getProviderId())) {
            return !ComponentModelUtils.isEnabled(component);
        }

        return !ComponentModelUtils.hasEnabledScimComponent(jobModel.getRealm());
    }

    private void executeJob(ScimSyncJobModel jobModel, SynchronizationResult result) throws ScimException, SyncException {
        ScimSyncJobQueue job = jobModel.getJob();

        if (job == null) {
            log.error("Scim sync job is null. Cannot execute job.");
            return;
        }

        String action = job.getAction();

        switch (action) {
            case CREATE_USER:
                createUser(jobModel, result);
                break;
            case CREATE_USER_EXTERNAL:
                createUserExternal(jobModel, result);
                break;
            case DELETE_USER:
                deleteUser(jobModel, result);
                break;
            case CREATE_GROUP:
                createOrUpdateGroup(jobModel, false);
                break;
            case UPDATE_GROUP:
                createOrUpdateGroup(jobModel, true);
                break;
            case DELETE_GROUP:
                deleteGroup(jobModel);
                break;
            case JOIN_GROUP:
                joinGroup(jobModel);
                break;
            case LEAVE_GROUP:
                leaveGroup(jobModel);
                break;
            case ADD_ROLE_TO_GROUP:
                assignRoleToGroup(jobModel);
                break;
            case REMOVE_ROLE_FROM_GROUP:
                unassignRoleFromGroup(jobModel);
                break;
            case ADD_ROLE_TO_USER:
                assignRoleToUser(jobModel);
                break;
            case REMOVE_ROLE_FROM_USER:
                unassignRoleFromUser(jobModel);
                break;
            default:
                log.warnf("Unknown action %s for SCIM sync job %s", action, job.getId());
                break;
        }
    }

    private void createUserExternal(ScimSyncJobModel jobModel, SynchronizationResult result) throws ScimException, SyncException {
        UserModel userModel = jobModel.getUser();
        RealmModel realmModel = jobModel.getRealm();

        if (userModel == null) {
            throw new SyncException("Cannot create external user. Could not find user by id: %s", jobModel.getJob().getUserId());
        }

        ComponentEntity componentEntity = ComponentModelUtils
                .getComponents(session.getKeycloakSessionFactory(), realmModel.getId(),
                        SkssStorageProviderFactory.PROVIDER_ID)
                .findFirst()
                .orElse(null);

        if (componentEntity == null) {
            throw new SyncException("Could not create external user. Cannot find appropriate component.");
        }

        jobModel.setComponent(realmModel.getComponent(componentEntity.getId()));

        createUserCommon(jobModel, result);
    }

    private void createUser(ScimSyncJobModel jobModel, SynchronizationResult result) throws ScimException, SyncException {
        UserModel userModel = jobModel.getUser();
        ComponentModel componentModel = jobModel.getComponent();
        RealmModel realmModel = jobModel.getRealm();
        ScimSyncJobQueue job = jobModel.getJob();

        if (userModel == null) {
            throw new SyncException("Could not create user. Could not find user by id: %s", job.getUserId());
        }

        if (userModel.getFederationLink() == null) {
            throw new SyncException("Could not create user. User with username %s does not have a federation link.", userModel.getUsername());
        }

        if (job.getComponentId() != null && !job.getComponentId().equals(userModel.getFederationLink())) {
            throw new SyncException("Could not create user. User with username %s is not managed by federation plugin with id %s.", userModel.getUsername(), job.getComponentId());
        }

        if (componentModel == null) {
            componentModel = realmModel.getComponent(userModel.getFederationLink());
        }

        if (!componentModel.getProviderId().equals(SkssStorageProviderFactory.PROVIDER_ID)) {
            throw new SyncException("Could not create user %s. Federated user component is not of the correct type.", userModel.getUsername());
        }

        createUserCommon(jobModel, result);
    }

    private void createUserCommon(ScimSyncJobModel jobModel, SynchronizationResult result) throws ScimException {
        ComponentModel componentModel = jobModel.getComponent();
        RealmModel realmModel = jobModel.getRealm();
        UserModel userModel = jobModel.getUser();

        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);

        ScimUserAdapter scimUserAdapter = new ScimUserAdapter(session, realmModel, componentModel, userModel);
        scimClient.createOrUpdateUser(scimUserAdapter, result);

        if (result != null) {
            List<GroupModel> userGroups = userModel.getGroupsStream().collect(Collectors.toList());
            
            session.groups().getGroupsStream(realmModel).forEach(group -> {
                if (userGroups.stream().anyMatch(userGroup -> userGroup.getId().equals(group.getId()))) {
                    enquerer.enqueueGroupJoinJob(realmModel.getId(), group.getId(), userModel.getId());
                } else {
                    enquerer.enqueueGroupLeaveJob(realmModel.getId(), group.getId(), userModel.getId());
                }
            });
        }
    }

    private void deleteUser(ScimSyncJobModel jobModel, SynchronizationResult result) throws ScimException, SyncException {
        ComponentModel componentModel = jobModel.getComponent();
        RealmModel realmModel = jobModel.getRealm();
        ScimSyncJobQueue job = jobModel.getJob();

        if (componentModel == null) {
            if (job.getComponentId() == null) {
                throw new SyncException("Appropriate component is needed to delete user.");
            }

            componentModel = realmModel.getComponent(job.getComponentId());
        }

        if (!componentModel.getProviderId().equals(SkssStorageProviderFactory.PROVIDER_ID)) {
            throw new SyncException("Could not delete user. Federated user component is not of the correct type.");
        }

        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);
        scimClient.deleteUser(job.getExternalId());

        if (result != null) {
            result.increaseRemoved();
        }
    }

    private void assignRoleToUser(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        assignOrUnassignRoleOnUser(jobModel, true);
    }

    private void unassignRoleFromUser(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        assignOrUnassignRoleOnUser(jobModel, false);
    }

    private void assignOrUnassignRoleOnUser(ScimSyncJobModel jobModel, boolean join) throws ScimException, SyncException {
        UserModel userModel = jobModel.getUser();
        RoleModel roleModel = jobModel.getRole();
        ScimSyncJobQueue job = jobModel.getJob();
        RealmModel realmModel = jobModel.getRealm();

        if (userModel == null) {
            throw new SyncException("Could not find user by id: %s. Canceling assign/unassign role to user action.", job.getUserId());
        }

        if (roleModel == null) {
            throw new SyncException("Could not find role by id: %s. Canceling assign/unassign role to user action.", job.getUserId());
        }

        if (userModel.hasDirectRole(roleModel) != join) {
            logSupersededJob(job);
            return;
        }

        ComponentModel componentModel = getComponentModel(jobModel);
        ScimUserAdapter scimUserAdapter = new ScimUserAdapter(session, realmModel, componentModel, userModel);

        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);

        if (join) {
            scimClient.assignRoleToUser(scimUserAdapter, roleModel);
        } else {
            scimClient.unassignRoleFromUser(scimUserAdapter, roleModel);
        }
    }

    private void createOrUpdateGroupOnComponent(ScimSyncJobModel jobModel, ComponentModel componentModel, boolean updateOnly) throws ScimException, SyncException {
        GroupModel groupModel = jobModel.getGroup();
        RealmModel realmModel = jobModel.getRealm();

        if (groupModel == null) {
            throw new SyncException("Create/update group failed. Could not find group by id: " + jobModel.getJob().getGroupId());
        }

        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);

        ScimGroupAdapter scimGroupAdapter = new ScimGroupAdapter(session, groupModel, realmModel.getId(),
                componentModel.getId());

        if (updateOnly) {
            scimClient.updateGroup(scimGroupAdapter);
        } else {
            scimClient.createOrUpdateGroup(scimGroupAdapter);
        }
    }

    private void createOrUpdateGroup(ScimSyncJobModel jobModel, boolean updateOnly) throws ScimException, SyncException {
        ComponentModel componentModel = getComponentModel(jobModel);
        createOrUpdateGroupOnComponent(jobModel, componentModel, updateOnly);
    }

    private ComponentModel getComponentModel(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        ComponentModel componentModel = jobModel.getComponent();
        RealmModel realmModel = jobModel.getRealm();

        if (componentModel == null) {
            List<ComponentModel> components = ComponentModelUtils
                .getComponents(session.getKeycloakSessionFactory(), realmModel, SkssStorageProviderFactory.PROVIDER_ID)
                .collect(Collectors.toList());

            componentModel = components.stream()
                .filter(c -> SkssStorageProviderFactory.PROVIDER_ID.equals(c.getName()))
                .findFirst()
                .orElse(null);
        }

        if (componentModel == null) {
            throw new SyncException("Group could not be synced. Federated user component could not be acquired. ProviderId: " +
                SkssStorageProviderFactory.PROVIDER_ID + ", Realm: " + realmModel.getName()
            );
        }

        return componentModel;
    }

    private void deleteGroup(ScimSyncJobModel jobModel) throws ScimException {
        RealmModel realmModel = jobModel.getRealm();

        for (ComponentModel component : ComponentModelUtils
                .getComponents(session.getKeycloakSessionFactory(), realmModel, SkssStorageProviderFactory.PROVIDER_ID)
                .collect(Collectors.toList())) {
            ScimClient2 scimClient = ScimClient2Factory.getClient(component);

            ScimGroupAdapter scimGroupAdapter = new ScimGroupAdapter(session, jobModel.getJob().getGroupId(), realmModel.getId(),
                    component.getId());
            scimClient.deleteGroup(scimGroupAdapter.getExternalId());
            scimGroupAdapter.removeExternalId();
        }
    }

    private void joinGroup(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        leaveOrJoinGroup(jobModel, true);
    }

    private void leaveGroup(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        leaveOrJoinGroup(jobModel, false);
    }

    private void leaveOrJoinGroup(ScimSyncJobModel jobModel, boolean join) throws ScimException, SyncException {
        UserModel userModel = jobModel.getUser();
        ComponentModel componentModel = jobModel.getComponent();
        GroupModel groupModel = jobModel.getGroup();
        ScimSyncJobQueue job = jobModel.getJob();
        RealmModel realmModel = jobModel.getRealm();

        if (userModel == null) {
            throw new SyncException("User with id %s cannot be found. Canceling leave/group action.", job.getUserId());
        }

        if (userModel != null && userModel.getFederationLink() == null) {
            throw new SyncException("User with username %s does not have a federation link. Canceling leave/group action.",
                    userModel.getUsername());
        }

        if (groupModel == null) {
            throw new SyncException("Could not find group by id: %s. Canceling leave/group action.", job.getUserId());
        }

        boolean member = userModel.getGroupsStream().anyMatch(group -> group.getId().equals(groupModel.getId()));
        if (member != join) {
            logSupersededJob(job);
            return;
        }

        ScimUserAdapter scimUserAdapter = new ScimUserAdapter(session, realmModel, componentModel, userModel);

        if (scimUserAdapter.getExternalId() == null) {
            if (!join) {
                // The user has never been synced to SCIM — they cannot be a member of any
                // SCIM group, so a leave is a no-op.
                log.debugf("Skipping groupLeave for user %s: user has no SCIM external id.", userModel.getId());
                return;
            }
            // Creating the user enqueues a join job for each of the user's groups again.
            enquerer.enqueueUserCreateJob(realmModel.getId(), componentModel.getId(), userModel.getId());
            return;
        }

        ScimGroupAdapter scimGroupAdapter = new ScimGroupAdapter(session, groupModel, realmModel.getId(),
                componentModel.getId());
        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);

        if (scimGroupAdapter.getExternalId() == null) {
            if (!join) {
                // The group has never been synced to SCIM — the user cannot be a member
                // of it on the SCIM side, so a leave is a no-op.
                log.debugf("Skipping groupLeave for group %s: group has no SCIM external id.", groupModel.getId());
                return;
            }
            // Not as a separate job: every join of the group would push that job back again, so it never ran.
            scimClient.createOrUpdateGroup(scimGroupAdapter);
        }

        if (join) {
            scimClient.joinGroup(scimGroupAdapter, scimUserAdapter);
        } else {
            scimClient.leaveGroup(scimGroupAdapter, scimUserAdapter);
        }
    }

    private void assignRoleToGroup(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        assignOrUnassignRoleOnGroup(jobModel, true);
    }

    private void unassignRoleFromGroup(ScimSyncJobModel jobModel) throws ScimException, SyncException {
        assignOrUnassignRoleOnGroup(jobModel, false);
    }

    private void assignOrUnassignRoleOnGroup(ScimSyncJobModel jobModel, boolean join) throws ScimException, SyncException {
        GroupModel groupModel = jobModel.getGroup();
        RoleModel roleModel = jobModel.getRole();
        ScimSyncJobQueue job = jobModel.getJob();
        RealmModel realmModel = jobModel.getRealm();

        if (groupModel == null) {
            throw new SyncException("Could not find group by id: %s. Canceling assign/unassign role to group action.", job.getUserId());
        }

        if (roleModel == null) {
            throw new SyncException("Could not find role by id: %s. Canceling assign/unassign role to group action.", job.getUserId());
        }

        if (groupModel.hasDirectRole(roleModel) != join) {
            logSupersededJob(job);
            return;
        }

        ComponentModel componentModel = getComponentModel(jobModel);
        ScimGroupAdapter scimGroupAdapter = new ScimGroupAdapter(session, groupModel, realmModel.getId(),
            componentModel.getId());

        ScimClient2 scimClient = ScimClient2Factory.getClient(componentModel);

        if (join) {
            scimClient.assignRoleToGroup(scimGroupAdapter, roleModel);
        } else {
            scimClient.unassignRoleFromGroup(scimGroupAdapter, roleModel);
        }
    }

    /** A job that waited in the queue must not undo a later change, such as a join job after the user left. */
    private static void logSupersededJob(ScimSyncJobQueue job) {
        log.infof("Skipping SCIM sync job %s with action %s, a later change in Keycloak reverted it.",
            job.getId(), job.getAction());
    }
}
