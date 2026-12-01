package dev.suvera.scim2.client;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockserver.integration.ClientAndServer;
import org.mockserver.matchers.Times;
import org.mockserver.model.MediaType;
import org.mockserver.verify.VerificationTimes;

import dev.suvera.scim2.schema.data.group.GroupRecord;
import dev.suvera.scim2.schema.data.misc.PatchRequest;
import dev.suvera.scim2.schema.enums.PatchOp;
import dev.suvera.scim2.schema.ex.ScimException;
import dev.suvera.scim2.schema.ex.ScimRateLimitedException;

/**
 * Unit tests for waiting on {@code 429 Too Many Requests} and {@code 503 Service Unavailable}. The waits are recorded
 * instead of slept, except in {@link #defaultTransportReallyWaits()}.
 */
public class ScimHttpTransportRateLimitTests {
    private static final Instant NOW = Instant.parse("2026-12-01T10:00:00.300Z");

    private ClientAndServer server;
    private final List<Duration> waits = new ArrayList<>();

    @Before
    public void start() {
        server = ClientAndServer.startClientAndServer(0);
    }

    @After
    public void stop() {
        server.stop();
    }

    private ScimHttpTransport transport(RequestAuthorizer authorizer) {
        return new ScimHttpTransport(HttpClient.newHttpClient(), Duration.ofSeconds(10), authorizer,
                ScimHttpTransport.MAX_RATE_LIMIT_WAIT, Clock.fixed(NOW, ZoneOffset.UTC), waits::add);
    }

    private HttpResponse<String> getUsers(ScimHttpTransport transport) throws Exception {
        return transport.send(HttpRequest.newBuilder(URI.create("http://localhost:" + server.getPort() + "/Users")).GET());
    }

    private void respondOnceWith(int status, String retryAfter) {
        org.mockserver.model.HttpResponse response = response().withStatusCode(status);
        if (retryAfter != null) {
            response.withHeader("Retry-After", retryAfter);
        }
        server.when(request().withPath("/Users"), Times.once()).respond(response);
    }

    private void respondAlwaysWith(int status, String retryAfter) {
        org.mockserver.model.HttpResponse response = response().withStatusCode(status);
        if (retryAfter != null) {
            response.withHeader("Retry-After", retryAfter);
        }
        server.when(request().withPath("/Users")).respond(response);
    }

    @Test
    public void tooManyRequestsIsSentAgainAfterRetryAfterSeconds() throws Exception {
        respondOnceWith(429, "1");
        respondAlwaysWith(200, null);

        HttpResponse<String> response = getUsers(transport(null));

        assertEquals(200, response.statusCode());
        assertEquals(List.of(Duration.ofSeconds(1)), waits);
        server.verify(request().withPath("/Users"), VerificationTimes.exactly(2));
    }

    @Test
    public void retryAfterHttpDateIsRoundedUpToWholeSeconds() throws Exception {
        // 4.7 s after NOW.
        respondOnceWith(429, DateTimeFormatter.RFC_1123_DATE_TIME.format(NOW.plusMillis(4700).atZone(ZoneOffset.UTC)));
        respondAlwaysWith(200, null);

        assertEquals(200, getUsers(transport(null)).statusCode());
        assertEquals(List.of(Duration.ofSeconds(5)), waits);
    }

    @Test
    public void retryAfterInThePastWaitsOneSecond() throws Exception {
        respondOnceWith(429, DateTimeFormatter.RFC_1123_DATE_TIME.format(NOW.minusSeconds(30).atZone(ZoneOffset.UTC)));
        respondAlwaysWith(200, null);

        assertEquals(200, getUsers(transport(null)).statusCode());
        assertEquals(List.of(Duration.ofSeconds(1)), waits);
    }

    @Test
    public void withoutRetryAfterTheWaitGrowsUntilTheLimit() throws Exception {
        respondAlwaysWith(429, null);

        HttpResponse<String> response = getUsers(transport(null));

        // 1 + 2 + 4 + 8 + 16 + 16 = 47 s; one more 16 s wait would go over the 60 s limit.
        assertEquals(429, response.statusCode());
        assertEquals(List.of(1L, 2L, 4L, 8L, 16L, 16L), waits.stream().map(Duration::toSeconds).toList());
        server.verify(request().withPath("/Users"), VerificationTimes.exactly(7));
    }

    @Test
    public void afterARequestGaveUpTheNextOneDoesNotWait() throws Exception {
        respondAlwaysWith(429, null);
        ScimHttpTransport transport = transport(null);
        getUsers(transport);
        waits.clear();

        // The fixed clock stays within the 16 s of the last wait that didn't fit.
        assertEquals(429, getUsers(transport).statusCode());
        assertTrue(waits.isEmpty());
        server.verify(request().withPath("/Users"), VerificationTimes.exactly(8));
    }

    @Test
    public void retryAfterOverTheLimitIsNotWaitedFor() throws Exception {
        respondAlwaysWith(429, "120");

        HttpResponse<String> response = getUsers(transport(null));

        assertEquals(429, response.statusCode());
        assertTrue(waits.isEmpty());
        server.verify(request().withPath("/Users"), VerificationTimes.once());
    }

    @Test
    public void retryAfterThatDoesNotFitTheRestOfTheLimitIsNotWaitedFor() throws Exception {
        respondOnceWith(429, "50");
        respondAlwaysWith(429, "20");

        assertEquals(429, getUsers(transport(null)).statusCode());
        assertEquals(List.of(Duration.ofSeconds(50)), waits);
    }

    @Test
    public void serviceUnavailableWithRetryAfterIsSentAgain() throws Exception {
        respondOnceWith(503, "2");
        respondAlwaysWith(200, null);

        assertEquals(200, getUsers(transport(null)).statusCode());
        assertEquals(List.of(Duration.ofSeconds(2)), waits);
    }

    @Test
    public void serviceUnavailableWithoutRetryAfterFailsAtOnce() throws Exception {
        respondAlwaysWith(503, null);

        assertEquals(503, getUsers(transport(null)).statusCode());
        assertTrue(waits.isEmpty());
        server.verify(request().withPath("/Users"), VerificationTimes.once());
    }

    @Test
    public void refreshedCredentialsAreKeptWhileWaitingForTheRateLimit() throws Exception {
        server.when(request().withPath("/Users").withHeader("Authorization", "Bearer old"))
                .respond(response().withStatusCode(401));
        server.when(request().withPath("/Users").withHeader("Authorization", "Bearer new"), Times.once())
                .respond(response().withStatusCode(429).withHeader("Retry-After", "1"));
        server.when(request().withPath("/Users").withHeader("Authorization", "Bearer new"))
                .respond(response().withStatusCode(200).withBody("ok"));

        AtomicReference<String> token = new AtomicReference<>("Bearer old");
        AtomicInteger refreshes = new AtomicInteger();
        RequestAuthorizer authorizer = refresh -> {
            if (refresh) {
                refreshes.incrementAndGet();
                token.set("Bearer new");
            }
            return token.get();
        };

        HttpResponse<String> response = getUsers(transport(authorizer));

        assertEquals(200, response.statusCode());
        assertEquals(1, refreshes.get());
        assertEquals(List.of(Duration.ofSeconds(1)), waits);
    }

    @Test
    public void defaultTransportReallyWaits() throws Exception {
        respondOnceWith(429, "1");
        respondAlwaysWith(200, null);
        ScimHttpTransport transport = new Scim2ClientBuilder("http://localhost").buildTransport();

        long start = System.nanoTime();
        assertEquals(200, getUsers(transport).statusCode());
        long millis = Duration.ofNanos(System.nanoTime() - start).toMillis();
        assertTrue("took " + millis + " ms", millis >= 1000);
    }

    @Test
    public void clientThrowsRateLimitedExceptionWhenTheLimitOutlastsTheWait() throws Exception {
        serveDiscoveryEndpoints();
        respondAlwaysWith(429, "3600");
        Scim2Client client = new Scim2ClientBuilder("http://localhost:" + server.getPort()).build();

        assertThrows(ScimRateLimitedException.class, () -> client.filterUser("userName", "john"));
    }

    @Test
    public void patchFailsOnServerErrorInsteadOfReturningTheStatus() throws Exception {
        serveDiscoveryEndpoints();
        server.when(request().withMethod("PATCH").withPath("/Groups/g1")).respond(response().withStatusCode(504)
                .withBody("<html>504 Gateway Time-out</html>"));
        Scim2Client client = new Scim2ClientBuilder("http://localhost:" + server.getPort()).build();
        PatchRequest<GroupRecord> patch = new PatchRequest<>(GroupRecord.class);
        patch.addOperation(PatchOp.ADD, "members", List.of());

        ScimException e = assertThrows(ScimException.class, () -> client.patchGroup("g1", patch));
        assertTrue(e.getMessage(), e.getMessage().contains("504"));
    }

    private void serveDiscoveryEndpoints() throws IOException {
        serve("/ServiceProviderConfig", "/service-provider-config.json");
        serve("/ResourceTypes", "/resource-types.json");
        serve("/Schemas", "/schemas.json");
    }

    private void serve(String path, String resource) throws IOException {
        try (InputStream body = getClass().getResourceAsStream(resource)) {
            server.when(request().withMethod("GET").withPath(path)).respond(response().withStatusCode(200)
                    .withBody(new String(body.readAllBytes(), StandardCharsets.UTF_8), MediaType.APPLICATION_JSON));
        }
    }
}
