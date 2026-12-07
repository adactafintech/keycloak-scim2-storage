package dev.suvera.keycloak.scim2.storage.events;

import static org.junit.Assert.assertEquals;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.Test;
import org.keycloak.component.ComponentModel;
import org.keycloak.connections.jpa.JpaConnectionProvider;
import org.keycloak.events.Event;
import org.keycloak.events.EventType;
import org.keycloak.events.admin.AdminEvent;
import org.keycloak.events.admin.OperationType;
import org.keycloak.events.admin.ResourceType;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.RealmModel;
import org.keycloak.models.RealmProvider;

import dev.suvera.keycloak.scim2.storage.storage.JobEnqueuer;
import dev.suvera.keycloak.scim2.storage.storage.SkssStorageProviderFactory;

public class ScimEventListenerTests {
    private final List<String> enqueuedUserIds = new ArrayList<>();

    @Test
    public void updateProfileWithoutUserIdIsSkipped() {
        // Review Profile in the first broker login flow fires UPDATE_PROFILE before the user exists.
        Event event = new Event();
        event.setType(EventType.UPDATE_PROFILE);
        event.setRealmId("realm-id");

        // No session and no job queue: the listener must return before it uses either.
        new ScimEventListener(null, null).onEvent(event);
    }

    @Test
    public void createdUserIsNotEnqueuedAgain() {
        // SkssStorageProvider.addUser enqueued it in the same transaction.
        listener().onEvent(userEvent(OperationType.CREATE), true);

        assertEquals(List.of(), enqueuedUserIds);
    }

    @Test
    public void updatedUserIsEnqueued() {
        listener().onEvent(userEvent(OperationType.UPDATE), true);

        assertEquals(List.of("user-id"), enqueuedUserIds);
    }

    private ScimEventListener listener() {
        KeycloakSession session = session();
        JobEnqueuer jobQueue = new JobEnqueuer(session) {
            @Override
            public void enqueueUserCreateJob(String realmId, String userId) {
                enqueuedUserIds.add(userId);
            }
        };
        return new ScimEventListener(session, jobQueue);
    }

    private static AdminEvent userEvent(OperationType operationType) {
        AdminEvent event = new AdminEvent();
        event.setRealmId("realm-id");
        event.setResourceType(ResourceType.USER);
        event.setOperationType(operationType);
        event.setResourcePath("users/user-id");
        event.setRepresentation("{\"username\":\"jdoe\"}");
        return event;
    }

    /** A session whose realm has an enabled SCIM provider. */
    private static KeycloakSession session() {
        ComponentModel scim = new ComponentModel();
        scim.setProviderId(SkssStorageProviderFactory.PROVIDER_ID);
        RealmModel realm = stub(RealmModel.class, (name, args) -> switch (name) {
            case "getId", "getName" -> "realm-id";
            case "getComponentsStream" -> Stream.of(scim);
            default -> null;
        });
        RealmProvider realms = stub(RealmProvider.class, (name, args) -> name.equals("getRealm") ? realm : null);
        JpaConnectionProvider jpa = stub(JpaConnectionProvider.class, (name, args) -> null);
        return stub(KeycloakSession.class, (name, args) -> switch (name) {
            case "realms" -> realms;
            case "getProvider" -> args[0] == JpaConnectionProvider.class ? jpa : null;
            default -> null;
        });
    }

    private interface Answer {
        Object answer(String name, Object[] args);
    }

    @SuppressWarnings("unchecked")
    private static <T> T stub(Class<T> type, Answer answer) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type },
                (proxy, method, args) -> answer.answer(method.getName(), args));
    }
}
