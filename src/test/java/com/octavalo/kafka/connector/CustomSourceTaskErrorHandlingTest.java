package com.octavalo.kafka.connector;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.octavalo.kafka.connector.TaskTestSupport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/** Error classification and shutdown behavior of CustomSourceTask. */
class CustomSourceTaskErrorHandlingTest {

    private TaskTestSupport support;
    private Map<String, String> props;

    @BeforeEach
    void setUp() {
        support = new TaskTestSupport();
        props = baseProps();
    }

    @AfterEach
    void tearDown() {
        support.close();
    }

    private CustomSourceTask startWithPollFailure(RuntimeException failure) {
        CustomSourceTask task = support.startTask(props);
        when(support.lastConsumer().poll(any(Duration.class))).thenThrow(failure);
        return task;
    }

    // ------------------------------------------------------------- BUG-4

    @Test
    @DisplayName("[BUG-4] poll() before start() fails the task instead of retrying forever")
    void pollWithoutStartIsFatal() {
        CustomSourceTask task = new CustomSourceTask();
        ConnectException e = assertThrows(ConnectException.class, task::poll);
        assertFalse(e instanceof RetriableException,
                "the consumer is missing, which retrying won't fix, yet it was reported as " + e.getClass().getSimpleName());
    }

    @Test
    @DisplayName("[BUG-4] Invalid task config is reported as such, not as a 'Kafka error'")
    void configErrorIsNotReportedAsKafkaError() {
        CustomSourceTask task = new CustomSourceTask();
        ConnectException e = assertThrows(ConnectException.class, () -> task.start(Collections.emptyMap()));
        assertTrue(e.getMessage().contains("Task configuration cannot be null or empty"),
                "unexpected message: " + e.getMessage());
    }

    @Test
    @DisplayName("A missing required property gives a clear message when the task starts")
    void missingRequiredPropertyIsReportedClearly() {
        Map<String, String> bad = new HashMap<>(props);
        bad.remove("source.topic");
        CustomSourceTask task = new CustomSourceTask();
        ConnectException e = assertThrows(ConnectException.class, () -> task.start(bad));
        String messages = e.getMessage() + " / " + (e.getCause() == null ? "" : e.getCause().getMessage());
        assertTrue(messages.contains("source.topic"), "the property name should be in the error: " + messages);
    }

    // ------------------------------------------------------------- BUG-8

    @Test
    @DisplayName("Temporary Kafka errors during poll are retriable")
    void transientErrorIsRetriable() {
        CustomSourceTask task = startWithPollFailure(new TimeoutException("broker slow"));
        assertThrows(RetriableException.class, task::poll);
    }

    @Test
    @DisplayName("[BUG-8] Authorization errors during poll fail the task instead of retrying forever")
    void authorizationErrorIsFatal() {
        CustomSourceTask task = startWithPollFailure(
                new TopicAuthorizationException(Collections.singleton(SOURCE_TOPIC)));
        ConnectException e = assertThrows(ConnectException.class, task::poll);
        assertFalse(e instanceof RetriableException,
                "missing ACLs won't fix themselves; with endless retries the task looks RUNNING but copies nothing");
    }

    @Test
    @DisplayName("[BUG-8] Authentication errors during poll fail the task instead of retrying forever")
    void authenticationErrorIsFatal() {
        CustomSourceTask task = startWithPollFailure(new SaslAuthenticationException("bad credentials"));
        ConnectException e = assertThrows(ConnectException.class, task::poll);
        assertFalse(e instanceof RetriableException, "bad credentials won't fix themselves");
    }

    // ------------------------------------------------------------- BUG-3

    @Test
    @DisplayName("[BUG-3] stop() from another thread interrupts poll() and never closes the consumer during a poll")
    void stopDuringPollIsThreadSafe() throws Exception {
        CustomSourceTask task = support.startTask(props);
        KafkaConsumer<byte[], byte[]> consumer = support.lastConsumer();

        CountDownLatch pollEntered = new CountDownLatch(1);
        CountDownLatch wokenUp = new CountDownLatch(1);
        AtomicBoolean inPoll = new AtomicBoolean(false);
        AtomicInteger closedDuringPoll = new AtomicInteger();
        AtomicInteger closeCalls = new AtomicInteger();

        when(consumer.poll(any(Duration.class))).thenAnswer(inv -> {
            inPoll.set(true);
            try {
                pollEntered.countDown();
                if (wokenUp.await(2, TimeUnit.SECONDS)) {
                    throw new WakeupException();
                }
                return ConsumerRecords.empty();
            } finally {
                inPoll.set(false);
            }
        });
        doAnswer(inv -> {
            wokenUp.countDown();
            return null;
        }).when(consumer).wakeup();
        doAnswer(inv -> {
            closeCalls.incrementAndGet();
            if (inPoll.get()) {
                closedDuringPoll.incrementAndGet();
            }
            return null;
        }).when(consumer).close(any(Duration.class));
        doAnswer(inv -> {
            closeCalls.incrementAndGet();
            if (inPoll.get()) {
                closedDuringPoll.incrementAndGet();
            }
            return null;
        }).when(consumer).close();

        AtomicReference<Throwable> pollFailure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                task.poll();
            } catch (InterruptedException expectedOnShutdown) {
                // allowed: Connect treats this as a normal exit
            } catch (Throwable t) {
                pollFailure.set(t);
            }
        }, "connect-task-thread");
        worker.start();
        assertTrue(pollEntered.await(2, TimeUnit.SECONDS));

        long stopStarted = System.nanoTime();
        task.stop();                       // called from the herder thread, as SourceTask#stop allows
        worker.join(5000);
        long stoppedAfterMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStarted);

        assertFalse(worker.isAlive(), "poll() never returned after stop()");
        verify(consumer, atLeastOnce()).wakeup();
        assertEquals(0, closedDuringPoll.get(), "KafkaConsumer.close() ran while poll() was in progress on another thread");
        assertEquals(1, closeCalls.get(), "consumer should be closed exactly once");
        assertNull(pollFailure.get(), "poll() failed during shutdown: " + pollFailure.get());
        assertTrue(stoppedAfterMs < 1500, "stop() should interrupt the poll right away, it took " + stoppedAfterMs + "ms");
    }

    @Test
    @DisplayName("stop() is safe to call twice after start()")
    void stopIsIdempotent() {
        CustomSourceTask task = support.startTask(props);
        assertDoesNotThrow(() -> {
            task.stop();
            task.stop();
        });
    }
}
