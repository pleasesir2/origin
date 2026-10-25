package org.playmore.common.transport.grpc.cluster;

import io.grpc.Status;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class ClusterInvokerAsyncTest {

    @Test
    public void nonIdempotentInvocationShouldNotAllowAutomaticRetry() {
        assertEquals(0, ClusterInvoker.allowedRetries(ClusterStrategy.FAILOVER, 3, false));
        assertEquals(3, ClusterInvoker.allowedRetries(ClusterStrategy.FAILOVER, 3, true));
        assertEquals(0, ClusterInvoker.allowedRetries(ClusterStrategy.FAILFAST, 3, true));
    }

    @Test
    public void failoverShouldRetryAfterAsyncUnavailable() {
        AtomicInteger attempts = new AtomicInteger();

        ClusterInvoker.invokeAsync(ClusterStrategy.FAILOVER, () -> {
            int current = attempts.incrementAndGet();
            return current < 3
                    ? CompletableFuture.failedFuture(Status.UNAVAILABLE.asRuntimeException())
                    : CompletableFuture.completedFuture(null);
        }, 2, 1000, 3, "async-failover").join();

        assertEquals(3, attempts.get());
    }

    @Test
    public void failoverShouldRetryAfterDeadline() {
        AtomicInteger attempts = new AtomicInteger();

        ClusterInvoker.invokeAsync(ClusterStrategy.FAILOVER, () -> {
            int current = attempts.incrementAndGet();
            return current == 1
                    ? CompletableFuture.failedFuture(Status.DEADLINE_EXCEEDED.asRuntimeException())
                    : CompletableFuture.completedFuture(null);
        }, 1, 1000, 3, "deadline-failover").join();

        assertEquals(2, attempts.get());
    }

    @Test
    public void failoverShouldNotRetryBusinessFailure() {
        AtomicInteger attempts = new AtomicInteger();
        CompletableFuture<Void> result = ClusterInvoker.invokeAsync(ClusterStrategy.FAILOVER, () -> {
            attempts.incrementAndGet();
            return CompletableFuture.failedFuture(Status.INVALID_ARGUMENT.asRuntimeException());
        }, 3, 1000, 3, "business-failure");

        assertThrows(CompletionException.class, result::join);
        assertEquals(1, attempts.get());
    }

    @Test
    public void failoverFutureShouldTerminateOnlyOnce() {
        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger terminalSignals = new AtomicInteger();
        CompletableFuture<Void> result = ClusterInvoker.invokeAsync(ClusterStrategy.FAILOVER, () -> {
            int current = attempts.incrementAndGet();
            return current == 1
                    ? CompletableFuture.failedFuture(Status.UNAVAILABLE.asRuntimeException())
                    : CompletableFuture.completedFuture(null);
        }, 1, 1000, 3, "single-terminal");
        result.whenComplete((ignored, error) -> terminalSignals.incrementAndGet());

        result.join();

        assertEquals(2, attempts.get());
        assertEquals(1, terminalSignals.get());
    }

    @Test
    public void failfastShouldExposeAsyncFailureWithoutRetry() {
        AtomicInteger attempts = new AtomicInteger();
        CompletableFuture<Void> result = ClusterInvoker.invokeAsync(ClusterStrategy.FAILFAST, () -> {
            attempts.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("failed"));
        }, 3, 1000, 3, "async-failfast");

        assertThrows(CompletionException.class, result::join);
        assertEquals(1, attempts.get());
    }

    @Test
    public void failsafeShouldSwallowAsyncFailureWithoutRetry() {
        AtomicInteger attempts = new AtomicInteger();

        ClusterInvoker.invokeAsync(ClusterStrategy.FAILSAFE, () -> {
            attempts.incrementAndGet();
            return CompletableFuture.failedFuture(new IllegalStateException("ignored"));
        }, 3, 1000, 3, "async-failsafe").join();

        assertEquals(1, attempts.get());
    }
}
