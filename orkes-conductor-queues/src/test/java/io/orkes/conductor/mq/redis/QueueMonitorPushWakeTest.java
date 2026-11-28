/*
 * Copyright 2026 Orkes, Inc.
 * <p>
 * Licensed under the Orkes Community License (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 * <p>
 * https://github.com/orkes-io/licenses/blob/main/community/LICENSE.txt
 * <p>
 * Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */
package io.orkes.conductor.mq.redis;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;

import io.orkes.conductor.mq.QueueMessage;
import io.orkes.conductor.mq.redis.QueueMonitorWakeRaceTest.ManualExecutor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A message pushed in this process is delivered to a waiting or arriving consumer without waiting
 * out the poller's idle backoff, which grows up to the consumer's wait time. Backoff timers fire
 * here only when the test fires them, so a delivery that depends on one never happens.
 */
class QueueMonitorPushWakeTest {

    private static final int WAIT_MS = 500;

    private final ManualExecutor pollExecutor = new ManualExecutor();
    private final ManualTimers timers = new ManualTimers();

    @Test
    void aPushRightAfterAnEmptyPollWakesTheWaitingConsumer() throws Exception {
        StoreMonitor monitor = new StoreMonitor(pollExecutor, timers);
        Future<List<QueueMessage>> consumer = popInBackground(monitor);
        backOffToTheWaitTime();

        // the poller has just found the queue empty, and its next poll is a backoff away
        monitor.pending.add("m1");
        monitor.notifyMessageReady();

        assertDelivered(consumer);
    }

    @Test
    void aConsumerArrivingAfterAPushIsNotLeftWaitingForTheBackoff() throws Exception {
        StoreMonitor monitor = new StoreMonitor(pollExecutor, timers);
        Future<List<QueueMessage>> first = popInBackground(monitor);
        backOffToTheWaitTime();
        assertEquals(0, first.get(5, TimeUnit.SECONDS).size(), "the first consumer found nothing");

        // pushed while no consumer waits; the poller is still in its backoff
        monitor.pending.add("m1");
        monitor.notifyMessageReady();

        assertDelivered(popInBackground(monitor));
    }

    @Test
    void aPushThatLandsDuringAPollIsFetchedWithoutWaitingForTheBackoff() throws Exception {
        StoreMonitor monitor = new StoreMonitor(pollExecutor, timers);
        Future<List<QueueMessage>> consumer = popInBackground(monitor);
        backOffToTheWaitTime();

        AtomicBoolean pushed = new AtomicBoolean();
        monitor.afterRead =
                () -> {
                    if (pushed.compareAndSet(false, true)) {
                        // the push lands just after the store answered this poll
                        monitor.pending.add("m1");
                        monitor.notifyMessageReady();
                    }
                };
        timers.fireLast(); // the next poll: empty, while the push lands
        pollExecutor.runNext();

        // polled again within the push-wake batch window, not after the backoff
        assertTrue(
                timers.lastDelayMillis() <= 5,
                "next poll in "
                        + timers.lastDelayMillis()
                        + " ms, not the "
                        + WAIT_MS
                        + " ms backoff");
        timers.fireLast();
        assertDelivered(consumer);
    }

    /** Runs the poller, firing each backoff, until the backoff is the consumer's wait time. */
    private void backOffToTheWaitTime() throws InterruptedException {
        awaitPollTask();
        pollExecutor.runNext();
        for (int i = 0; i < 20 && timers.lastDelayMillis() < WAIT_MS; i++) {
            timers.fireLast();
            pollExecutor.runNext();
        }
        assertEquals(WAIT_MS, timers.lastDelayMillis(), "the idle backoff grew to the wait time");
    }

    /**
     * Runs any poll the consumer's wait wakes, and checks the message arrived well before it times
     * out.
     */
    private void assertDelivered(Future<List<QueueMessage>> consumer) throws Exception {
        long deadline = System.currentTimeMillis() + WAIT_MS - 100;
        while (!consumer.isDone() && System.currentTimeMillis() < deadline) {
            Runnable poll = pollExecutor.tasks.poll(5, TimeUnit.MILLISECONDS);
            if (poll != null) {
                poll.run();
            }
        }
        List<QueueMessage> got = consumer.get(5, TimeUnit.SECONDS);
        assertEquals(
                1, got.size(), "the pushed message reached the consumer without a backoff firing");
        assertEquals("m1", got.get(0).getId());
    }

    private void awaitPollTask() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5_000;
        while (pollExecutor.tasks.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(1);
        }
        assertTrue(!pollExecutor.tasks.isEmpty(), "the consumer started the poller");
    }

    private static Future<List<QueueMessage>> popInBackground(QueueMonitor monitor) {
        FutureTask<List<QueueMessage>> pop =
                new FutureTask<>(() -> monitor.pop(1, WAIT_MS, TimeUnit.MILLISECONDS));
        new Thread(pop, "consumer").start();
        return pop;
    }

    /** A queue in memory; {@code afterRead} runs after each read of it, as a push could land. */
    static final class StoreMonitor extends QueueMonitor {
        final ConcurrentLinkedQueue<String> pending = new ConcurrentLinkedQueue<>();
        volatile Runnable afterRead = () -> {};

        StoreMonitor(ExecutorService executor, ScheduledExecutorService scheduler) {
            super("push-wake-queue", executor, scheduler);
        }

        @Override
        protected List<String> pollMessages(double now, double maxTime, int batchSize) {
            List<String> out = new ArrayList<>();
            String id;
            while (out.size() / 2 < batchSize && (id = pending.poll()) != null) {
                out.add(id);
                out.add(String.valueOf(now));
            }
            afterRead.run();
            return out;
        }

        @Override
        protected long queueSize() {
            return pending.size();
        }

        @Override
        protected long readySize(double now) {
            return pending.size();
        }

        @Override
        protected double lowestScore() {
            return -1;
        }
    }

    /** Records each backoff; one fires only when the test fires it. */
    static final class ManualTimers extends AbstractExecutorService
            implements ScheduledExecutorService {
        private final List<Timer> scheduled = new CopyOnWriteArrayList<>();

        long lastDelayMillis() {
            return scheduled.isEmpty() ? -1 : scheduled.get(scheduled.size() - 1).delayMillis;
        }

        void fireLast() {
            scheduled.get(scheduled.size() - 1).fire();
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            Timer timer = new Timer(command, unit.toMillis(delay));
            scheduled.add(timer);
            return timer;
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(
                Runnable command, long initialDelay, long period, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(
                Runnable command, long initialDelay, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void execute(Runnable command) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void shutdown() {}

        @Override
        public List<Runnable> shutdownNow() {
            return new ArrayList<>();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }
    }

    static final class Timer implements ScheduledFuture<Object> {
        private final Runnable task;
        final long delayMillis;
        private final AtomicBoolean done = new AtomicBoolean();

        Timer(Runnable task, long delayMillis) {
            this.task = task;
            this.delayMillis = delayMillis;
        }

        void fire() {
            if (done.compareAndSet(false, true)) {
                task.run();
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return done.compareAndSet(false, true);
        }

        @Override
        public boolean isCancelled() {
            return done.get();
        }

        @Override
        public boolean isDone() {
            return done.get();
        }

        @Override
        public Object get() {
            throw new UnsupportedOperationException();
        }

        @Override
        public Object get(long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delayMillis, TimeUnit.MILLISECONDS);
        }

        @Override
        public int compareTo(Delayed o) {
            return Long.compare(getDelay(TimeUnit.MILLISECONDS), o.getDelay(TimeUnit.MILLISECONDS));
        }
    }
}
