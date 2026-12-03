package dev.suvera.keycloak.scim2.storage.storage;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.junit.Test;
import org.keycloak.connections.jpa.JpaConnectionProvider;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.KeycloakTransaction;
import org.keycloak.models.KeycloakTransactionManager;
import org.keycloak.models.RealmProvider;
import org.keycloak.timer.ScheduledTask;
import org.keycloak.timer.TimerProvider;

import dev.suvera.keycloak.scim2.storage.jpa.ScimSyncJobQueue;
import jakarta.persistence.EntityManager;
import jakarta.persistence.TypedQuery;

public class JobEnqueuerTests {
    private final List<KeycloakTransaction> afterCompletion = new ArrayList<>();
    private final List<ScheduledTask> scheduled = new ArrayList<>();
    private final List<Object> persisted = new ArrayList<>();
    private final List<Object> found = new ArrayList<>();
    /** What the duplicate check finds in the queue. */
    private List<ScimSyncJobQueue> queued = Collections.emptyList();

    @Test
    public void jobIsScheduledOnlyAfterTheCommit() {
        new JobEnqueuer(session()).enqueueUserCreateJob("realm-id", "user-id");

        assertEquals(1, persisted.size());
        assertTrue("scheduled before the commit", scheduled.isEmpty());

        KeycloakTransaction transaction = afterCompletion.get(0);
        transaction.begin();
        transaction.commit();
        assertEquals(1, scheduled.size());
    }

    @Test
    public void jobIsNotScheduledAfterARollback() {
        new JobEnqueuer(session()).enqueueUserCreateJob("realm-id", "user-id");

        KeycloakTransaction transaction = afterCompletion.get(0);
        transaction.begin();
        transaction.rollback();
        assertTrue(scheduled.isEmpty());
    }

    @Test
    public void taskSendsTheQueuedJobAndDoesNotSaveAGoneJobAgain() {
        ScimSyncJobQueue existing = new ScimSyncJobQueue();
        existing.setId("queued-job-id");
        queued = List.of(existing);
        new JobEnqueuer(session()).enqueueUserCreateJob("realm-id", "user-id");
        // Only the queued job, to reset its retry count: the new one is not saved.
        assertEquals(List.of(existing), persisted);

        KeycloakTransaction transaction = afterCompletion.get(0);
        transaction.begin();
        transaction.commit();
        // The task's session doesn't find the job: another run sent it in the meantime.
        scheduled.get(0).run(session());

        assertEquals(List.of("queued-job-id"), found);
        assertEquals("the task saved the job again", List.of(existing), persisted);
    }

    private KeycloakSession session() {
        EntityManager em = stub(EntityManager.class, Map.of(
            "persist", args -> persisted.add(args[0]),
            "find", args -> {
                found.add(args[1]);
                return null;
            },
            "createQuery", args -> stub(TypedQuery.class, Map.of("getResultList", a -> queued))));
        JpaConnectionProvider jpa = stub(JpaConnectionProvider.class, Map.of("getEntityManager", args -> em));
        TimerProvider timer = stub(TimerProvider.class, Map.of("scheduleTask", args -> scheduled.add((ScheduledTask) args[0])));
        KeycloakTransactionManager transactions = stub(KeycloakTransactionManager.class,
            Map.of("enlistAfterCompletion", args -> afterCompletion.add((KeycloakTransaction) args[0])));
        RealmProvider realms = stub(RealmProvider.class, Map.of());

        return stub(KeycloakSession.class, Map.of(
            "getProvider", args -> args[0] == TimerProvider.class ? timer : args[0] == JpaConnectionProvider.class ? jpa : null,
            "getTransactionManager", args -> transactions,
            "realms", args -> realms));
    }

    /**
     * A stub that answers the named methods; other methods return the stub itself when it fits the return type,
     * as fluent setters do, and otherwise null or the default value of a primitive.
     */
    @SuppressWarnings("unchecked")
    private static <T> T stub(Class<T> type, Map<String, Function<Object[], Object>> answers) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] { type }, (proxy, method, args) -> {
            Function<Object[], Object> answer = answers.get(method.getName());
            if (answer != null) {
                Object value = answer.apply(args);
                return method.getReturnType() == void.class ? null : value;
            }
            if (method.getName().equals("hashCode")) {
                return System.identityHashCode(proxy);
            }
            if (method.getName().equals("equals")) {
                return proxy == args[0];
            }
            if (method.getReturnType().isInstance(proxy)) {
                return proxy;
            }
            if (method.getReturnType() == boolean.class) {
                return false;
            }
            if (method.getReturnType() == int.class || method.getReturnType() == long.class) {
                return method.getReturnType() == int.class ? (Object) 0 : (Object) 0L;
            }
            return null;
        });
    }

    @Test
    public void stubAnswersFluentCalls() {
        // Guards the stub itself: the duplicate check chains setParameter and setMaxResults.
        TypedQuery<?> query = stub(TypedQuery.class, Map.of());
        assertNotNull(query.setMaxResults(1));
    }
}
