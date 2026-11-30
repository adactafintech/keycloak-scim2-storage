package dev.suvera.scim2.client;

import org.jboss.logging.Logger;

import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Sends SCIM requests with {@link java.net.http.HttpClient}: adds the Authorization header, retries once with
 * refreshed credentials after a 401, waits and sends the request again while the server rate limits it, and logs
 * each exchange at debug level.
 */
final class ScimHttpTransport {
    private static final Logger log = Logger.getLogger(ScimHttpTransport.class);
    private static final int UNAUTHORIZED = 401;
    private static final int TOO_MANY_REQUESTS = 429;
    private static final int SERVICE_UNAVAILABLE = 503;
    private static final String RETRY_AFTER = "Retry-After";

    /**
     * The total wait per request. It is low on purpose: jobs started by events run on the single Keycloak timer
     * thread, which other scheduled tasks share, and each job runs in one transaction (default timeout 300 s) that
     * can send several requests.
     */
    static final Duration MAX_RATE_LIMIT_WAIT = Duration.ofSeconds(60);
    private static final Duration FIRST_BACKOFF = Duration.ofSeconds(1);
    private static final Duration MAX_BACKOFF = Duration.ofSeconds(16);
    // Also applies to "Retry-After: 0" and to a date in the past, so that every wait counts against the limit.
    private static final Duration MIN_WAIT = Duration.ofSeconds(1);

    /** Waits between two attempts; tests replace it. */
    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    private final HttpClient client;
    private final Duration requestTimeout;
    private final RequestAuthorizer authorizer;
    private final Duration maxRateLimitWait;
    private final Clock clock;
    private final Sleeper sleeper;
    // After a request gave up, the next ones don't wait until then: a long queue of jobs fails fast instead of
    // keeping the timer thread busy for a minute per job.
    private volatile Instant noWaitUntil = Instant.MIN;

    ScimHttpTransport(HttpClient client, Duration requestTimeout, RequestAuthorizer authorizer) {
        this(client, requestTimeout, authorizer, MAX_RATE_LIMIT_WAIT, Clock.systemUTC(),
                duration -> Thread.sleep(duration.toMillis()));
    }

    ScimHttpTransport(HttpClient client, Duration requestTimeout, RequestAuthorizer authorizer,
            Duration maxRateLimitWait, Clock clock, Sleeper sleeper) {
        this.client = client;
        this.requestTimeout = requestTimeout;
        this.authorizer = authorizer;
        this.maxRateLimitWait = maxRateLimitWait;
        this.clock = clock;
        this.sleeper = sleeper;
    }

    /**
     * Whether the server refused the request because of a rate limit: {@code 429}, or {@code 503} with
     * {@code Retry-After}. A {@code 503} without {@code Retry-After} usually means that the server is down, so the
     * client doesn't wait for it.
     */
    static boolean isRateLimited(HttpResponse<?> response) {
        int status = response.statusCode();
        return status == TOO_MANY_REQUESTS
                || status == SERVICE_UNAVAILABLE && response.headers().firstValue(RETRY_AFTER).isPresent();
    }

    /**
     * Sends the request. While the server rate limits it, waits for the time in {@code Retry-After} (without the
     * header: 1, 2, 4, 8, 16, 16... seconds) and sends it again, for at most {@link #MAX_RATE_LIMIT_WAIT} in total.
     * Returns the last response, which is still rate limited when the next wait would go over that limit.
     */
    HttpResponse<String> send(HttpRequest.Builder builder) throws IOException, InterruptedException {
        builder.timeout(requestTimeout);
        Duration limit = clock.instant().isBefore(noWaitUntil) ? Duration.ZERO : maxRateLimitWait;
        Duration waited = Duration.ZERO;
        Duration backoff = FIRST_BACKOFF;
        while (true) {
            HttpResponse<String> response = sendAuthorized(builder);
            if (!isRateLimited(response)) {
                return response;
            }

            Optional<Duration> retryAfter = retryAfter(response);
            Duration wait = retryAfter.orElse(backoff);
            if (wait.compareTo(MIN_WAIT) < 0) {
                wait = MIN_WAIT;
            }
            if (wait.compareTo(limit.minus(waited)) > 0) {
                noWaitUntil = clock.instant().plus(wait.compareTo(maxRateLimitWait) > 0 ? maxRateLimitWait : wait);
                return response;
            }

            HttpRequest request = response.request();
            log.infof("The SCIM server answered %d to %s %s. Sending the request again in %d s.",
                    response.statusCode(), request.method(), request.uri().getRawPath(), wait.toSeconds());
            sleeper.sleep(wait);
            waited = waited.plus(wait);
            if (retryAfter.isEmpty()) {
                Duration doubled = backoff.multipliedBy(2);
                backoff = doubled.compareTo(MAX_BACKOFF) > 0 ? MAX_BACKOFF : doubled;
            }
        }
    }

    private HttpResponse<String> sendAuthorized(HttpRequest.Builder builder) throws IOException, InterruptedException {
        if (authorizer == null) {
            return exchange(builder.build());
        }

        HttpResponse<String> response = exchange(withAuthorization(builder, authorizer.authorization(false)));
        if (response.statusCode() == UNAUTHORIZED) {
            String refreshed = authorizer.authorization(true);
            if (refreshed != null) {
                response = exchange(withAuthorization(builder, refreshed));
            }
        }
        return response;
    }

    /** {@code Retry-After} as delay-seconds or as an HTTP date, rounded up to whole seconds. */
    private Optional<Duration> retryAfter(HttpResponse<?> response) {
        String value = response.headers().firstValue(RETRY_AFTER).map(String::trim).orElse("");
        if (value.isEmpty()) {
            return Optional.empty();
        }

        if (value.chars().allMatch(c -> c >= '0' && c <= '9')) {
            try {
                return Optional.of(Duration.ofSeconds(Long.parseLong(value)));
            } catch (NumberFormatException e) {
                // More seconds than a long holds: far over any wait limit.
                return Optional.of(ChronoUnit.FOREVER.getDuration());
            }
        }

        try {
            ZonedDateTime date = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME);
            Duration delay = Duration.between(clock.instant(), date.toInstant());
            if (delay.isNegative()) {
                return Optional.of(Duration.ZERO);
            }
            return Optional.of(delay.plusSeconds(1).minusNanos(1).truncatedTo(ChronoUnit.SECONDS));
        } catch (DateTimeParseException e) {
            log.debugf("Ignoring a Retry-After header that is neither seconds nor an HTTP date: %s", value);
            return Optional.empty();
        }
    }

    private static HttpRequest withAuthorization(HttpRequest.Builder builder, String authorization) {
        if (authorization != null) {
            builder.setHeader("Authorization", authorization);
        }
        return builder.build();
    }

    private HttpResponse<String> exchange(HttpRequest request) throws IOException, InterruptedException {
        long start = System.nanoTime();
        if (log.isDebugEnabled()) {
            log.debugf("HTTP %s %s%n%s", request.method(), request.uri(), describe(request.headers()));
        }

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());

        if (log.isDebugEnabled()) {
            log.debugf("HTTP %d for %s %s in %.1fms%n%s", response.statusCode(), request.method(), request.uri(),
                    (System.nanoTime() - start) / 1e6d, describe(response.headers()));
        }
        return response;
    }

    /** Header dump for debug logs, with credentials masked. */
    private static String describe(HttpHeaders headers) {
        return headers.map().entrySet().stream()
                .map(e -> e.getKey() + ": " + ("authorization".equalsIgnoreCase(e.getKey()) ? "***" : String.join(", ", e.getValue())))
                .collect(Collectors.joining("\n"));
    }
}
