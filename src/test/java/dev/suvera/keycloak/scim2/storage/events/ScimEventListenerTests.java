package dev.suvera.keycloak.scim2.storage.events;

import org.junit.Test;
import org.keycloak.events.Event;
import org.keycloak.events.EventType;

public class ScimEventListenerTests {

    @Test
    public void updateProfileWithoutUserIdIsSkipped() {
        // Review Profile in the first broker login flow fires UPDATE_PROFILE before the user exists.
        Event event = new Event();
        event.setType(EventType.UPDATE_PROFILE);
        event.setRealmId("realm-id");

        // No session and no job queue: the listener must return before it uses either.
        new ScimEventListener(null, null).onEvent(event);
    }
}
