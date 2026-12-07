# Keycloak SCIM 2.0 Outbound Provisioning — Agent Instructions

This is the single instructions file for AI coding agents (Claude Code, GitHub Copilot and others that read `AGENTS.md`). Do not add a `CLAUDE.md` or `.github/copilot-instructions.md` next to it: Claude Code reads `AGENTS.md` only when there is no `CLAUDE.md`.

## Build & Test

These are the commands CI runs (`.github/workflows/build.yml`), once per supported Keycloak version.

```bash
# Build the deployable jar for one Keycloak version (tests are skipped by default)
mvn -B clean package -Dkeycloak.version=26.8.2
# Output: target/scim2-provisioning-keycloak-26.8.2-jar-with-dependencies.jar

# Build and run all tests (unit + integration) against one Keycloak version; requires Docker
mvn -B clean verify -Dkeycloak.version=26.8.2 -P run-integration-tests

# Run a single test class
mvn verify -Dkeycloak.version=26.8.2 -P run-integration-tests -Dtest=UserSyncTests
```

- Supported Keycloak versions: read them from the `keycloak` matrix in `.github/workflows/build.yml`, the
  single source of truth (do not copy the list into other docs). The default `keycloak.version` is set in
  `pom.xml`. Check every change against all supported versions.
- Use `-Dkeycloak.version=<version>`. The `keycloak-*` profiles in `pom.xml` are shortcuts for local builds;
  CI does not use them.
- To add a Keycloak version, run `.github/scripts/keycloak-versions.sh add <version>`: it updates the
  matrix and adds a `pom.xml` profile.
- Tests are **skipped by default**. The `run-integration-tests` profile enables them and runs them in the
  `integration-test` phase (after `package`), because `UserSyncTests` mounts
  `target/*-jar-with-dependencies.jar` into a real Keycloak container via Testcontainers. So use
  `verify`, not `test`.
- Unit tests (`ScimHttpTransportTests`, `SkssStorageProviderFactoryTests`) use MockServer and do not need
  Docker, but they also only run with the profile.

## CI/CD

- `ci.yml` (pull requests): the build matrix plus a "Release preview" job that says whether merging will
  publish a release, and fails if the `pom.xml` version is lower than the highest tag.
- `release.yml` (push to `master`): when the `pom.xml` version is not tagged yet, creates the tag and a GitHub
  Release with one jar per Keycloak version.
- `keycloak-version-check.yml` (weekly and manual): when the latest stable Keycloak release is not in the
  matrix yet, opens a PR that adds it (via `.github/scripts/keycloak-versions.sh`). It uses a GitHub App
  token (secrets `KEYCLOAK_BOT_CLIENT_ID`, `KEYCLOAK_BOT_PRIVATE_KEY`) so that CI runs on the PR.
- Dependabot (`.github/dependabot.yml`, weekly): one grouped PR for GitHub Actions, one for Maven minor and
  patch updates, one per Maven major update. It ignores `org.keycloak:*`, the Keycloak-provided libraries
  (their versions follow the oldest supported Keycloak), `maven-assembly-plugin` 3.7.0+, and the
  Jakarta Validation 3.1 / Hibernate Validator 9 upgrade. Keep these ignores in sync with `pom.xml`.

## Architecture

This is a **Keycloak User Federation SPI extension** that propagates user/group lifecycle events from Keycloak to an external SCIM 2.0 service provider.

### Two package namespaces

- **`dev.suvera.keycloak.scim2.storage.*`** — Keycloak SPI integration (event listeners, JPA entities, sync job queue, storage provider)
- **`dev.suvera.scim2.*`** — Self-contained SCIM 2.0 schema model and HTTP client library (schemas, resource types, records, `Scim2Client` interface)

### Data flow

1. Keycloak user/group events are captured by `ScimEventListener` (admin events) and trigger calls to `JobEnqueuer`. An admin user create is the exception: `SkssStorageProvider.addUser` has already enqueued the user, and a database query in the listener would flush the new user inside the admin transaction. If that flush fails, Keycloak only logs KC-SERVICES0085, rolls the transaction back and still answers 201 Created.
2. `JobEnqueuer` persists a `ScimSyncJobQueue` JPA entity (table `SCIM_SYNC_JOB_QUEUE`) representing a pending action. Only after the transaction commits does it schedule a timer task (500 ms) that loads the job by its id and sends it; before the commit the task can't see the job and would save it a second time under the same id. A job that is gone was sent by another run and is skipped, never saved again.
3. On "Synchronize changed users", `ScimSyncRunner` fetches the ids of the pending jobs of the provider's realm (where `processed` is 0–2) once, ordered by `createdOn` and id, and executes each job once, in its own transaction, via `ScimSyncJob`. It doesn't fetch again until the queue is empty, because failed jobs stay pending, and it doesn't page by `createdOn`, because `CREATED_ON` is `DATETIME` and comparing it with a parameter isn't exact on SQL Server. A job whose transaction fails (a deadlock, a constraint violation) gets a retry counted in a new transaction, and the run goes on with the next job. A job that fails is retried once per run.
4. `ScimSyncJob` resolves the job type and calls `ScimClient2` (backed by `Scim2ClientImpl`, which sends requests through `ScimHttpTransport` on `java.net.http.HttpClient`) to perform the SCIM operation.
5. On success the job is dequeued; on `ScimException` the `processed` counter is incremented (max retries = 2); other exceptions remove the job. On `ScimRateLimitedException` the job stays queued with an unchanged counter, and `ScimSyncRunner` stops sending for the rest of the run (a full sync only queues the remaining users).
6. Group membership and role jobs compare their action with the current state in Keycloak before they send it, so a job that waited in the queue doesn't undo a later change. A join job creates a group that isn't on the SCIM server yet in the same call; a separate group create job would be pushed back by every other join of that group and never run.

### SCIM HTTP client

- `Scim2ClientBuilder` builds the client: HTTP/1.1, connect and request timeouts (provider settings, defaults 10 s / 100 s), optional trust-all TLS (`allowSelfSigned`, an opt-in provider setting that applies to that client only).
- `ScimHttpTransport` adds the `Authorization` header and retries once with refreshed credentials after a 401. On `429`, and on `503` with `Retry-After`, it waits (`Retry-After`, or 1, 2, 4, 8, 16 s) and sends again, for at most 60 s per request (after a request gave up, the next ones skip the wait for a while); `Scim2ClientImpl` turns a response that is still rate limited into `ScimRateLimitedException`, and a PATCH answered with 5xx into `ScimException` (callers ignore the PATCH status, so the job would count as done). The limit is low because event jobs run on Keycloak's single timer thread and each job runs in one transaction (300 s default timeout). `OAuthTokenAuthorizer` gets and caches the token from `<authorityUrl>/protocol/openid-connect/token` (password grant when username and password are set, otherwise client credentials).

### SPI registration

All Keycloak SPI providers are registered via Java SPI in `src/main/resources/META-INF/services/`:
- `UserStorageProviderFactory` → `SkssStorageProviderFactory` (provider ID: `skss-scim2-storage`)
- `EventListenerProviderFactory` → `ScimEventListenerProviderFactory`
- `JpaEntityProviderFactory` → `SkssJpaEntityProviderFactory`
- `LDAPStorageMapperFactory` → `LDAPEventMapperFactory`
- `IdentityProviderMapper` → `IdentityProviderEventMapper`

### Database schema

Managed via Liquibase (`src/main/resources/META-INF/skss-changelog.xml`). Custom tables:
- `SCIM_SYNC_JOB_QUEUE` — async job queue with retry tracking
- `FED_GROUP_ATTRIBUTE` — group attribute storage for federation-linked groups

## Key Conventions

- **Fat jar deployment**: The artifact is a `jar-with-dependencies` jar deployed to `/opt/keycloak/providers/` (then `kc.sh build`). Libraries that every supported Keycloak version has on its runtime classpath are `provided` (all `keycloak-*`, Jackson, Guava, commons-lang3/io/collections4, JBoss Logging, …); only the rest is bundled. Before changing a scope, check the real runtime classpath of every supported version (`kc.sh build`, then `lib/quarkus/quarkus-application.dat`), not just the jars on disk.
- **maven-assembly-plugin stays at 3.6.0**: 3.7.0+ ignores the project's dependency mediation and bundles transitive copies of provided libraries.
- **SCIM client caching**: `ScimClient2Factory` maintains a `ConcurrentHashMap` of `ScimClient2` instances keyed on `ComponentModel.getId()`. Clients are rebuilt when the component's config hash (`ScimClient2.getClientHashFromModel`) changes; include new client-relevant settings in that hash.
- **Provider settings**: defined in `SkssStorageProviderFactory`; secrets use `ProviderConfigProperty.PASSWORD` with `.secret(true)` so Keycloak masks them in the admin API and exports. Validate settings in `validateConfiguration`.
- **Lombok on JPA entities**: `ScimSyncJobQueue` and `FederatedGroupAttributeEntity` use `@Data`/`@ToString` — avoid adding Lombok annotations that conflict with JPA (e.g., `@EqualsAndHashCode` on `@Entity`).
- **Job deduplication**: `enqueueJob` checks for an existing job with the same `action`, `userId`, `groupId` and `roleId` (a null matches only null) before persisting, preventing duplicate queued operations. Matching on fewer fields merges different jobs, for example the joins of two users to one group. The lookup matches a null field with `is null`, not with `(f = :p or (f is null and :p is null))`, so that the database can use the index `IDX_SCIM_JOB_QUEUE_LOOKUP` on `USER_ID`, `GROUP_ID` and `ACTION`.
- **Namespaces**: Jakarta EE APIs are used under `jakarta.*` (no `javax.*` Jakarta EE imports; JDK packages such as `javax.net.ssl` are fine).
- **Logging**: Uses `org.jboss.logging.Logger` everywhere (provided by Keycloak); no SLF4J or Log4j.
- **Releases**: bump the `<version>` in `pom.xml` to publish a release on merge to `master`.
