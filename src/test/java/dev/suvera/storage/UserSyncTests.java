package dev.suvera.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Properties;

import org.jboss.arquillian.junit.Arquillian;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestWatcher;
import org.junit.runner.Description;
import org.junit.runner.RunWith;
import org.keycloak.client.registration.ClientRegistrationException;
import org.keycloak.common.util.MultivaluedHashMap;
import org.keycloak.admin.client.resource.UserResource;
import org.keycloak.quickstart.test.FluentTestsHelper;
import org.keycloak.representations.idm.ComponentRepresentation;
import org.keycloak.representations.idm.GroupRepresentation;
import org.keycloak.representations.idm.RealmRepresentation;
import org.mockserver.integration.ClientAndServer;
import org.mockserver.matchers.MatchType;
import org.mockserver.matchers.TimeToLive;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.JsonBody;
import org.mockserver.model.MediaType;
import org.mockserver.verify.VerificationTimes;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.BindMode;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.ToStringConsumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import dev.suvera.helpers.FluentTestsHelperWithUserUpdate;
import dev.suvera.keycloak.scim2.storage.storage.SkssStorageProviderFactory;
import jakarta.ws.rs.core.Response;

@RunWith(Arquillian.class)
public class UserSyncTests {
    public static String KEYCLOAK_VERSION = "26.8.2";
    static {
        Properties properties = new Properties();
        try (InputStream input = UserSyncTests.class.getClassLoader().getResourceAsStream("test.properties")) {
            properties.load(input);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load test.properties", e);
        }
        String propertyValue = properties.getProperty("keycloak.version");
        if (!propertyValue.equals("${keycloak.version}")) {
            KEYCLOAK_VERSION = propertyValue;
        }
    }
    public static final int KEYCLOAK_PORT = 8080;
    public static final String PLUGIN_NAME = "scim2-provisioning-keycloak-%s-jar-with-dependencies.jar".formatted(KEYCLOAK_VERSION);
    public static final int MOCK_SERVER_PORT = 8081;
    public static final int DEBUG_PORT = 8787;
    // Keycloak reaches the MockServer running on the test host through Testcontainers host port exposure;
    // works on Linux runners, Docker Desktop and Docker-in-Docker alike.
    public static final String MOCK_SERVER_HOST = "host.testcontainers.internal";
    static {
        Testcontainers.exposeHostPorts(MOCK_SERVER_PORT);
    }

    private static FluentTestsHelperWithUserUpdate testsHelper;
    private static ClientAndServer mockServer;

    private static final ToStringConsumer keycloakLogs = new ToStringConsumer();

    // Started and stopped in beforeTestClass/afterTestClass: Testcontainers 2.x containers are no longer JUnit 4 rules.
    public static GenericContainer<?> keycloak = new GenericContainer<>("quay.io/keycloak/keycloak:" + KEYCLOAK_VERSION)
        .withExposedPorts(KEYCLOAK_PORT, DEBUG_PORT)
        .withCommand("start-dev --debug")
        .withEnv("KEYCLOAK_ADMIN", "admin")
        .withEnv("KEYCLOAK_ADMIN_PASSWORD", "admin")
        .withEnv("DEBUG_PORT", "*:" + DEBUG_PORT)
        .withFileSystemBind("./target/" + PLUGIN_NAME, "/opt/keycloak/providers/" + PLUGIN_NAME, BindMode.READ_ONLY)
        .withLogConsumer(keycloakLogs)
        .withStartupTimeout(Duration.ofMinutes(3));

    // Print the Keycloak server log when a test fails; provider errors only show up there.
    @Rule
    public TestWatcher dumpKeycloakLogOnFailure = new TestWatcher() {
        @Override
        protected void failed(Throwable e, Description description) {
            String[] lines = keycloakLogs.toUtf8String().split("\\R");
            System.out.println("===== Keycloak log for failed test " + description.getMethodName() + " (last 200 lines) =====");
            for (int i = Math.max(0, lines.length - 200); i < lines.length; i++) {
                System.out.println(lines[i]);
            }
        }
    };

    @BeforeClass
    public static void beforeTestClass() throws IOException {
        keycloak.start();
        testsHelper = new FluentTestsHelperWithUserUpdate("http://%s:%s".formatted(keycloak.getHost(), keycloak.getMappedPort(KEYCLOAK_PORT)),
                "admin", "admin",
                FluentTestsHelper.DEFAULT_ADMIN_REALM,
                FluentTestsHelper.DEFAULT_ADMIN_CLIENT,
                FluentTestsHelper.DEFAULT_TEST_REALM)
                .init();
    }

    @AfterClass
    public static void afterTestClass() {
        if (testsHelper != null) {
            testsHelper.close();
        }
        keycloak.stop();
    }

    @Before
    public void beforeTest() throws IOException, InterruptedException {
        testsHelper.importTestRealm("/test-realm.json");
        mockServer = initMockServer(false);
    }

    @After
    public void afterTest() {
        testsHelper.deleteTestRealm();

        if (mockServer != null) {
            mockServer.stop();
        }
    }

    @Test
    public void createNewUser() throws JsonProcessingException, ClientRegistrationException, InterruptedException, IOException {
        System.out.println("createNewUser started: %s".formatted(LocalDateTime.now()));

        addProvider();
        String username = "federated-user";
        testsHelper.createTestUser(username, "test-password");

        verifyUserCreate(mockServer, username, VerificationTimes.once());

        System.out.println("createNewUser finished: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void updateUser() throws ClientRegistrationException, InterruptedException, IOException {
        System.out.println("updateUser started: %s".formatted(LocalDateTime.now()));

        mockServer.stop();
        mockServer = initMockServer(true);

        addProvider();
        String username = "federated-user";
        String email = "federated@email.com";
        testsHelper.createTestUser(username, "passa");

        testsHelper.updateUserEmail(username, email);

        verifyUserEmailPatch(mockServer, "id-" + username, email, VerificationTimes.once());

        System.out.println("updateUser finished: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void patchUser() throws ClientRegistrationException, InterruptedException, IOException {
        System.out.println("patchUser started: %s".formatted(LocalDateTime.now()));

        mockServer.stop();
        mockServer = initMockServer(true);

        addProvider();
        String username = "federated-user";
        testsHelper.createTestUser(username, "passa");

        verifyUserPatch(mockServer, "id-" + username, VerificationTimes.once());

        System.out.println("patchUser finished: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void deleteUser() throws JsonProcessingException, ClientRegistrationException, InterruptedException {
        System.out.println("deleteUser started: %s".formatted(LocalDateTime.now()));

        addProvider();
        String username = "federated-user";
        testsHelper.createTestUser(username, "pass");

        // wait for the user to sync
        Thread.sleep(5000);

        testsHelper.deleteTestUser(username);

        verifyUserDelete(mockServer, "id-" + username, VerificationTimes.once());

        System.out.println("deleteUser finished: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void syncChangedUsers() throws ClientRegistrationException, IOException, InterruptedException {
        System.out.println("syncChangedUsers started: %s".formatted(LocalDateTime.now()));

        String notFederated, created, patched;
        notFederated = "not-federated-user";
        created = "federated-user-1";
        patched = "federated-user";

        testsHelper.createTestUser(notFederated, "pass");

        String providerId = addProvider();
        testsHelper.createTestUser(created, "pass");

        verifyUserCreate(mockServer, created, VerificationTimes.once());

        // simulate server unavailability - creates changed user sync job
        mockServer.stop();

        testsHelper.createTestUser(patched, "pass");

        // wait for the user to try sync
        Thread.sleep(5000);

        mockServer = initMockServer(true);
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");

        verifyUserCreate(mockServer, created, VerificationTimes.never());
        verifyUserPatch(mockServer, "id-" + patched, VerificationTimes.atLeast(1));

        System.out.println("syncChangedUsers finished: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void syncAllUsers() throws ClientRegistrationException, InterruptedException, IOException {
        System.out.println("syncAllUsers started: %s".formatted(LocalDateTime.now()));

        String notFederated, created, created2;
        notFederated = "not-federated-user";
        created = "federated-user-1";
        created2 = "federated-user-2";

        testsHelper.createTestUser(notFederated, "pass");

        String providerId = addProvider();
        testsHelper.createTestUser(created, "pass");

        verifyUserCreate(mockServer, created, VerificationTimes.once());

        // simulate server unavailability
        mockServer.stop();

        testsHelper.createTestUser(created2, "pass");

        // wait for the user to try sync
        Thread.sleep(5000);

        mockServer = initMockServer(false);
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerFullSync");

        verifyUserCreate(mockServer, created, VerificationTimes.once());
        verifyUserCreate(mockServer, created2, VerificationTimes.atLeast(1));

        System.out.println("syncAllUsers ended: %s".formatted(LocalDateTime.now()));
    }

    @Test
    public void rateLimitedCreateIsSentAgainAfterRetryAfter() throws Exception {
        String providerId = addProvider();
        rateLimitUserCreate(Times.once(), "1");
        String username = "federated-user";

        testsHelper.createTestUser(username, "pass");
        verifyUserCreate(mockServer, username, VerificationTimes.exactly(2));

        // The job succeeded, so it is not in the queue any more.
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");
        verifyUserCreate(mockServer, username, VerificationTimes.exactly(2));
    }

    @Test
    public void rateLimitedJobDoesNotUseUpItsRetries() throws Exception {
        String providerId = addProvider();
        // Longer than the client waits, so every attempt fails at once.
        rateLimitUserCreate(Times.unlimited(), "3600");
        String username = "federated-user";

        testsHelper.createTestUser(username, "pass");
        Thread.sleep(5000);
        // Before, three failed attempts dropped the job from the queue.
        for (int i = 0; i < 3; i++) {
            testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");
        }

        mockServer.stop();
        mockServer = initMockServer(false);
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");

        verifyUserCreate(mockServer, username, VerificationTimes.once());
    }

    @Test
    public void delayedJoinJobDoesNotUndoALaterLeave() throws Exception {
        enableScimEventListener();
        String providerId = addProvider();
        Response created = testsHelper.getTestRealmResource().groups().add(group("group-1"));
        String groupId = testsHelper.getCreatedId(created);
        String username = "federated-user";
        testsHelper.createTestUser(username, "pass");
        // Wait until the group and the user exist on the SCIM server.
        Thread.sleep(5000);

        UserResource user = user(username);
        user.joinGroup(groupId);
        user.leaveGroup(groupId);
        Thread.sleep(5000);
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");

        List<String> changes = groupMembershipChanges("id-group-1");
        assertTrue("no membership change was sent", !changes.isEmpty());
        assertEquals("remove id-" + username, changes.get(changes.size() - 1));
    }

    @Test
    public void joinsOfTwoUsersToOneGroupAreBothSent() throws Exception {
        enableScimEventListener();
        String providerId = addProvider();
        String groupId = testsHelper.getCreatedId(testsHelper.getTestRealmResource().groups().add(group("group-1")));
        testsHelper.createTestUser("user-a", "pass");
        testsHelper.createTestUser("user-b", "pass");
        Thread.sleep(5000);

        // Both join jobs fail and stay in the queue; before, the second one was taken for a duplicate of the first.
        mockServer.stop();
        user("user-a").joinGroup(groupId);
        user("user-b").joinGroup(groupId);
        Thread.sleep(5000);
        mockServer = initMockServer(false);
        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerChangedUsersSync");

        List<String> changes = groupMembershipChanges("id-group-1");
        assertTrue(changes.toString(), changes.contains("add id-user-a"));
        assertTrue(changes.toString(), changes.contains("add id-user-b"));
    }

    @Test
    public void fullSyncCreatesAMissingGroupOnceForAllItsMembers() throws Exception {
        String providerId = addProvider();
        List<String> usernames = List.of("user-1", "user-2", "user-3", "user-4", "user-5");
        for (String username : usernames) {
            testsHelper.createTestUser(username, "pass");
        }
        // Without the event listener, neither the group nor the memberships reach the SCIM server.
        String groupId = testsHelper.getCreatedId(testsHelper.getTestRealmResource().groups().add(group("group-1")));
        for (String username : usernames) {
            user(username).joinGroup(groupId);
        }
        Thread.sleep(5000);

        testsHelper.getTestRealmResource().userStorage().syncUsers(providerId, "triggerFullSync");
        Thread.sleep(10000);

        mockServer.verify(request().withMethod("POST").withPath("/Groups"), VerificationTimes.once());
        List<String> changes = groupMembershipChanges("id-group-1");
        for (String username : usernames) {
            assertTrue(changes.toString(), changes.contains("add id-" + username));
        }
    }

    private UserResource user(String username) {
        String id = testsHelper.getTestRealmResource().users().search(username, true).get(0).getId();
        return testsHelper.getTestRealmResource().users().get(id);
    }

    /** The membership operations sent for the group, in order, as "add id-user-a" or "remove id-user-a". */
    private List<String> groupMembershipChanges(String externalGroupId) throws IOException {
        List<String> changes = new java.util.ArrayList<>();
        ObjectMapper objectMapper = new ObjectMapper();
        for (HttpRequest patch : mockServer.retrieveRecordedRequests(
                request().withMethod("PATCH").withPath("/Groups/" + externalGroupId))) {
            for (JsonNode operation : objectMapper.readTree(patch.getBodyAsString()).get("Operations")) {
                for (JsonNode member : operation.get("value")) {
                    changes.add(operation.get("op").asText() + " " + member.get("value").asText());
                }
            }
        }
        return changes;
    }

    private void rateLimitUserCreate(Times times, String retryAfter) {
        // A higher priority than the success response that initMockServer sets up.
        mockServer
            .when(request().withMethod("POST").withPath("/Users"), times, TimeToLive.unlimited(), 10)
            .respond(response().withStatusCode(429).withHeader("Retry-After", retryAfter));
    }

    private void enableScimEventListener() {
        RealmRepresentation realm = testsHelper.getTestRealmResource().toRepresentation();
        realm.setEventsListeners(List.of("jboss-logging", "scim-event-listener"));
        realm.setAdminEventsEnabled(true);
        // The listener reads the group id from the representation of the admin event.
        realm.setAdminEventsDetailsEnabled(true);
        testsHelper.getTestRealmResource().update(realm);
    }

    private static GroupRepresentation group(String name) {
        GroupRepresentation group = new GroupRepresentation();
        group.setName(name);
        return group;
    }

    private String addProvider() throws JsonProcessingException, ClientRegistrationException {
        String providerId, username, password, clientId;
        providerId = SkssStorageProviderFactory.PROVIDER_ID;
        username = "scim-user";
        password = "scim-password";
        clientId = "scim-client";

        ComponentRepresentation provider = new ComponentRepresentation();
        provider.setProviderId(providerId);
        provider.setProviderType("org.keycloak.storage.UserStorageProvider");
        provider.setName(providerId);

        testsHelper.createDirectGrantClient(clientId);
        testsHelper.createTestUser(username, password);

        provider.setConfig(new MultivaluedHashMap<String, String>() {{
            putSingle("endPoint", "http://%s:%s".formatted(MOCK_SERVER_HOST, MOCK_SERVER_PORT));
            putSingle("authorityUrl",  "http://localhost:%d/realms/test".formatted(KEYCLOAK_PORT));
            putSingle("username", username);
            putSingle("password", password);
            putSingle("clientId", clientId);
        }});

        Response response = testsHelper.getTestRealmResource().components().add(provider);
        assertEquals(201, response.getStatus());

        return testsHelper.getCreatedId(response);
    }

    private ClientAndServer initMockServer(boolean returnsListResponseWithUser) throws IOException, InterruptedException {
        ClientAndServer mockServer = ClientAndServer.startClientAndServer(MOCK_SERVER_PORT);

        mockServer
            .when(
                request()
                .withMethod("GET")
                .withPath("/ServiceProviderConfig"))
            .respond(
                response()
                    .withStatusCode(200)
                    .withBody(loadStringResource("/service-provider-config.json"), MediaType.APPLICATION_JSON)
            );

        mockServer
            .when(
                request()
                .withMethod("GET")
                .withPath("/ResourceTypes"))
            .respond(
                response()
                    .withStatusCode(200)
                    .withBody(loadStringResource("/resource-types.json"), MediaType.APPLICATION_JSON)
            );

        mockServer
            .when(
                request()
                .withMethod("GET")
                .withPath("/Schemas"))
            .respond(
                response()
                    .withStatusCode(200)
                    .withBody(loadStringResource("/schemas.json"), MediaType.APPLICATION_JSON)
            );

        if (returnsListResponseWithUser) {
            mockServer
                .when(
                    request()
                    .withMethod("GET")
                    .withPath("/Users"))
                .respond(
                    response()
                        .withStatusCode(200)
                        .withBody(loadStringResource("/list-response-with-user.json"), MediaType.APPLICATION_JSON)
                );
        } else {
            mockServer
                .when(
                    request()
                    .withMethod("GET")
                    .withPath("/Users"))
                .respond(
                    response()
                        .withStatusCode(200)
                        .withBody(loadStringResource("/empty-list-response.json"), MediaType.APPLICATION_JSON)
                );
        }

        mockServer
            .when(
                request()
                .withMethod("POST")
                .withPath("/Users"))
            .respond(
                httpRequest -> {
                    ObjectMapper objectMapper = new ObjectMapper();
                    JsonNode jsonNode = objectMapper.readTree(httpRequest.getBody().toString());
                    ((ObjectNode) jsonNode).put("id", "id-" + jsonNode.get("userName").asText());

                    return response()
                        .withStatusCode(200)
                        .withBody(jsonNode.toString(), MediaType.APPLICATION_JSON);
                }
            );

        mockServer
            .when(
                request()
                .withMethod("GET")
                .withPath("/Groups"))
            .respond(
                response()
                    .withStatusCode(200)
                    .withBody(loadStringResource("/empty-list-response.json"), MediaType.APPLICATION_JSON)
            );

        mockServer
            .when(
                request()
                .withMethod("POST")
                .withPath("/Groups"))
            .respond(
                httpRequest -> {
                    ObjectMapper objectMapper = new ObjectMapper();
                    JsonNode jsonNode = objectMapper.readTree(httpRequest.getBody().toString());
                    ((ObjectNode) jsonNode).put("id", "id-" + jsonNode.get("displayName").asText());

                    return response()
                        .withStatusCode(201)
                        .withBody(jsonNode.toString(), MediaType.APPLICATION_JSON);
                }
            );

        mockServer
            .when(
                request()
                .withMethod("PATCH"))
            .respond(
                response()
                    .withStatusCode(200)
                    .withBody(loadStringResource("/user-resource.json"), MediaType.APPLICATION_JSON)
            );

        // wait for the mock server to start processing
        Thread.sleep(2000);
        return mockServer;
    }

    private void verifyUserCreate(ClientAndServer mockServer, String username, VerificationTimes times) throws InterruptedException {
        // wait for the request to finish
        Thread.sleep(5000);
        mockServer.verify(
            request()
            .withMethod("POST")
            .withPath("/Users")
            .withBody(
                JsonBody.json(
                    "{ \"userName\": \"%s\" }".formatted(username),
                    MatchType.ONLY_MATCHING_FIELDS
                )
            ),
            times
        );
    }

    private void verifyUserDelete(ClientAndServer mockServer, String userId, VerificationTimes times) throws InterruptedException {
        // wait for the request to finish
        Thread.sleep(5000);
        mockServer.verify(
            request()
            .withMethod("DELETE")
            .withPath("/Users/%s".formatted(userId)),
            times
        );
    }

    private void verifyUserEmailPatch(ClientAndServer mockServer, String userId, String email, VerificationTimes times) throws InterruptedException {
        // wait for the request to finish
        Thread.sleep(5000);
        mockServer.verify(
            request()
            .withMethod("PATCH")
            .withPath("/Users/%s".formatted(userId))
            .withBody(
                JsonBody.json(
                    "{ \"Operations\": [ { \"op\": \"add\", \"path\": \"emails[type eq work].value\", \"value\": \"%s\" } ] }".formatted(email),
                    MatchType.ONLY_MATCHING_FIELDS
                )
            ),
            times
        );
    }

    private void verifyUserPatch(ClientAndServer mockServer, String userId, VerificationTimes times) throws InterruptedException {
        // wait for the request to finish
        Thread.sleep(5000);
        mockServer.verify(
            request()
            .withMethod("PATCH")
            .withPath("/Users/%s".formatted(userId)),
            times
        );
    }

    private String loadStringResource(String path) throws IOException {
        try (InputStream fis = UserSyncTests.class.getResourceAsStream(path)) {
            return new String(fis.readAllBytes());
        }
    }
}
