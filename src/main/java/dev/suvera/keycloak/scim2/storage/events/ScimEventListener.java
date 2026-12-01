package dev.suvera.keycloak.scim2.storage.events;

import org.jboss.logging.Logger;
import org.jboss.logging.MDC;
import org.keycloak.events.Event;
import org.keycloak.events.EventListenerProvider;
import org.keycloak.events.EventType;
import org.keycloak.events.admin.AdminEvent;
import org.keycloak.events.admin.OperationType;
import org.keycloak.events.admin.ResourceType;
import org.keycloak.models.GroupModel;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.RealmModel;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import dev.suvera.keycloak.scim2.storage.migration.GroupMigrationHandler;
import dev.suvera.keycloak.scim2.storage.storage.ComponentModelUtils;
import dev.suvera.keycloak.scim2.storage.storage.JobEnqueuer;

public class ScimEventListener implements EventListenerProvider {
    private static final Logger log = Logger.getLogger(ScimEventListener.class);
    private static final String MDC_REALM_KEY = "kc.realmName";
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private JobEnqueuer jobQueue;
    private GroupMigrationHandler groupMigrationHandler;
    private final KeycloakSession session;

    public ScimEventListener(KeycloakSession session, JobEnqueuer jobQueue) {
        this.jobQueue = jobQueue;
        this.groupMigrationHandler = new GroupMigrationHandler(session);
        this.session = session;
    }

    @Override
    public void close() {
    }

    @Override
    public void onEvent(Event event) {
        // Review Profile in the first broker login flow fires UPDATE_PROFILE before the user exists.
        // The user is provisioned when the flow creates it, through SkssStorageProvider.addUser.
        if (event.getUserId() == null) {
            log.debugf("Skipping event %s without a user id", event.getType());
            return;
        }
        String realmId = event.getRealmId();
        RealmModel realm = session.realms().getRealm(realmId);
        MDC.put(MDC_REALM_KEY, resolveRealmName(realm, realmId));
        if (!ComponentModelUtils.hasEnabledScimComponent(realm)) {
            return;
        }
        if (event.getType() == EventType.UPDATE_PROFILE) {
            log.infof("Handling event: %s", event.getType());
            jobQueue.enqueueUserCreateJob(event.getRealmId(), event.getUserId());
        }
    }

    @Override
    public void onEvent(AdminEvent event, boolean includeRepresentation) {
        String realmId = event.getRealmId();
        RealmModel realm = session.realms().getRealm(realmId);
        MDC.put(MDC_REALM_KEY, resolveRealmName(realm, realmId));
        if (!ComponentModelUtils.hasEnabledScimComponent(realm)) {
            return;
        }
        ResourceType resourceType = event.getResourceType();

        if (resourceType == ResourceType.USER) {
            handleUserEvent(event);
        } else if (resourceType == ResourceType.GROUP) {
            handleGroupEvent(event);
        } else if (resourceType == ResourceType.GROUP_MEMBERSHIP) {
            handleGroupMembershipEvent(event);
        } else if (resourceType == ResourceType.REALM_ROLE) {
            // TBD: this is an interesting case, we might want to handle it differently
            // especially the delete operation. Delete operation removes the role from
            // the database, and from other resources that are using this role. However,
            // only role removal event is triggered. The unassigning of the role happen
            // silently as a side effect of the delete operation but does not trigger
            // any event.
            // 
            // CURRENTLY NOT SUPPORTED
            //
        } else if (resourceType == ResourceType.REALM_ROLE_MAPPING) {
            handleRoleMappingEvent(event);
        } else if (resourceType == ResourceType.REALM) {
            String resourcePath = event.getResourcePath();
            if (resourcePath != null && resourcePath.startsWith("group", 0)) {
                handleRealmGroupEvent(event);
            }
        }
    }

    private void handleUserEvent(AdminEvent event) {
        OperationType operationType = event.getOperationType();

        if (operationType == OperationType.CREATE || operationType == OperationType.UPDATE) {
            logEventHandlingMessage(event);

            JsonNode representationJson = readJsonString(event.getRepresentation());

            String userId = event.getResourcePath().split("/")[1];

            if (representationJson != null) {
                JsonNode usernameNode = representationJson.get("username");

                if (userId != null) {
                    if (operationType == OperationType.CREATE && usernameNode != null) {
                        jobQueue.enqueueUserCreateJobByUsername(event.getRealmId(), usernameNode.asText());
                    } else if (operationType == OperationType.UPDATE) {
                        jobQueue.enqueueUserCreateJob(event.getRealmId(), userId);
                    }
                }
            }
        }
    }

    private void handleGroupEvent(AdminEvent event) {
        OperationType operationType = event.getOperationType();
        String realmId = event.getRealmId();

        logEventHandlingMessage(event);
        
        // Group delete does not have representation json 
        if (operationType == OperationType.DELETE) {
            String groupId = event.getResourcePath();
            handleGroupDeleteEvent(event, groupId);
            return;
        }

        JsonNode representationJson = readJsonString(event.getRepresentation());
        if (representationJson != null) {
            JsonNode groupId = representationJson.get("id");

            if (shouldNotProcessGroup(event, realmId, groupId.asText())) {
                return;
            }
            if (groupId != null) {
                if (operationType == OperationType.CREATE) {
                    jobQueue.enqueueGroupCreateJob(realmId, groupId.asText());
                } else if (operationType == OperationType.UPDATE) {
                    jobQueue.enqueueGroupUpdateJob(realmId, groupId.asText());
                }
            }
        }
    }

    private boolean shouldNotProcessGroup(AdminEvent event, String realmId, String groupId) {
        RealmModel realm = session.realms().getRealm(realmId);
        GroupModel group = session.groups().getGroupById(realm, groupId);
        
        if (group != null && group.getParent() != null)
        {
            log.infof("Group %s (id %s) is not a top level group. Therefore it will not be synced to external system", group.getName(), groupId);
            return true;
        }

        return false;
    }


    private void handleGroupDeleteEvent(AdminEvent event, String groupId) {
        logEventHandlingMessage(event);
        // expected resource path: "groups/118e0637-d562-40ae-a357-e0b8bd71be6d"
        String[] splittedPath = event.getResourcePath().split("/");
        jobQueue.enqueueGroupDeleteJob(event.getRealmId(), splittedPath[splittedPath.length - 1]);
    }

    private void handleGroupMembershipEvent(AdminEvent event) {
        OperationType operationType = event.getOperationType();

        logEventHandlingMessage(event);
        // expected resource path:
        // "users/f420cd38-d492-4ba8-a452-52f662d171a3/groups/118e0637-d562-40ae-a357-e0b8bd71be6d"
        String[] splittedPath = event.getResourcePath().split("/");
        String userId = splittedPath[1];
        String groupId = splittedPath[splittedPath.length - 1];

        if (operationType == OperationType.CREATE) {
            jobQueue.enqueueGroupJoinJob(event.getRealmId(), groupId, userId);
        } else if (operationType == OperationType.DELETE) {
            jobQueue.enqueueGroupLeaveJob(event.getRealmId(), groupId, userId);
        }
    }

    private void handleRoleMappingEvent(AdminEvent event) {
        OperationType operationType = event.getOperationType();

        logEventHandlingMessage(event);
        // expected resource path:
        // "groups/d3540677-f31d-4f34-b25c-1425dbc84459/role-mappings/realm"
        // "users/059374b4-8fb0-43d4-8928-06ba13a160d2/role-mappings/realm"

        String[] splittedPath = event.getResourcePath().split("/");
        String resourceType = splittedPath[0];
        
        if (!resourceType.equals("groups") && !resourceType.equals("users")) {
            return;
        }

        JsonNode representationJson = readJsonString(event.getRepresentation());
        if (representationJson != null) {
            if (representationJson.isArray()) {
                for (JsonNode representationNode : representationJson) {
                    String roleName = representationNode.get("name").asText();
                    String roleId = representationNode.get("id").asText();
                    
                    if (operationType == OperationType.CREATE && resourceType.equals("users")) {
                        jobQueue.enqueueUserAssignRoleJob(event.getRealmId(), splittedPath[1], roleId, roleName);
                    } else if (operationType == OperationType.CREATE && resourceType.equals("groups")) {
                        jobQueue.enqueueGroupAssignRoleJob(event.getRealmId(), splittedPath[1], roleId, roleName);
                    } else if (operationType == OperationType.DELETE && resourceType.equals("users")) {
                        jobQueue.enqueueUserUnassignRoleJob(event.getRealmId(), splittedPath[1], roleId, roleName);
                    } else if (operationType == OperationType.DELETE && resourceType.equals("groups")) {
                        jobQueue.enqueueGroupUnassignRoleJob(event.getRealmId(), splittedPath[1], roleId, roleName);
                    }
                }
            }
        }
    }

    private void handleRealmGroupEvent(AdminEvent event) {
        logEventHandlingMessage(event);
        String groupJsonString = event.getRepresentation();

        try {
            groupMigrationHandler.handleGroup(event.getRealmId(), groupJsonString);
        } catch (Exception e) {
            log.errorf(e, "Error while handling migration of the group [%s]: %s", groupJsonString, e);
        }
    }

    private JsonNode readJsonString(String jsonString) {
        try {
            return objectMapper.readTree(jsonString);
        } catch (JsonProcessingException e) {
            log.errorf("Cannot read a JSON string: %s", e.getMessage(), e);
            return null;
        }
    }

    private void logEventHandlingMessage(AdminEvent event) {
        log.debugf("Handling admin event: %s, %s", event.getResourceType(), event.getOperationType());
    }

    private static String resolveRealmName(RealmModel realm, String realmId) {
        return realm != null ? realm.getName() : realmId;
    }
}
