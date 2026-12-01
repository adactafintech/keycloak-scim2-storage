package dev.suvera.scim2.schema.ex;

/**
 * The SCIM server still refuses the request because of a rate limit ({@code 429}, or {@code 503} with
 * {@code Retry-After}) after the client waited as long as it may. The request can succeed later, so a sync job that
 * fails with this exception stays in the queue without using up a retry.
 */
public class ScimRateLimitedException extends ScimException {
    public ScimRateLimitedException(String message) {
        super(message);
    }
}
