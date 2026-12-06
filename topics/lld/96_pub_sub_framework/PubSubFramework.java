import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe Pub-Sub Messaging Framework supporting:
 * - Topic management and per-topic monotonic sequence offsets
 * - Synchronous and isolated per-subscriber Asynchronous delivery (Actor Mailbox pattern)
 * - Message filtering, replay from offset, and error isolation with Dead-Letter Queue (DLQ)
 * - Graceful shutdown draining in-flight deliveries
 */
public class PubSubFramework {

    // ========================= Exceptions =========================

    public static class PubSubException extends RuntimeException {
        public PubSubException(String message) {
            super(message);
        }

        public PubSubException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static class TopicNotFoundException extends PubSubException {
        public TopicNotFoundException(String topic) {
            super("Topic not found: " + topic);
        }
    }

    public static class TopicAlreadyExistsException extends PubSubException {
        public TopicAlreadyExistsException(String topic) {
            super("Topic already exists: " + topic);
        }
    }

    public static class DuplicateSubscriberException extends PubSubException {
        public DuplicateSubscriberException(String topic, String subscriberId) {
            super("Subscriber '" + subscriberId + "' already subscribed to topic '" + topic + "'");
        }
    }

    public static class BrokerShutdownException extends PubSubException {
        public BrokerShutdownException(String message) {
            super(message);
        }
    }

    // ========================= Core Domain Models =========================

    public enum DispatchMode {
        SYNC,
        ASYNC_ISOLATED
    }

    public static final class Message<T> {
        private final String messageId;
        private final String topicName;
        private final T payload;
        private final Map<String, String> headers;
        private final Instant timestamp;
        private final long offset;

        public Message(String messageId, String topicName, T payload,
                       Map<String, String> headers, Instant timestamp, long offset) {
            this.messageId = Objects.requireNonNull(messageId, "messageId");
            this.topicName = Objects.requireNonNull(topicName, "topicName");
            this.payload = payload;
            this.headers = headers == null ? Map.of() : Map.copyOf(headers);
            this.timestamp = Objects.requireNonNull(timestamp, "timestamp");
            this.offset = offset;
        }

        public String getMessageId() { return messageId; }
        public String getTopicName() { return topicName; }
        public T getPayload() { return payload; }
        public Map<String, String> getHeaders() { return headers; }
        public Instant getTimestamp() { return timestamp; }
        public long getOffset() { return offset; }

        @Override
        public String toString() {
            return "Message{id='" + messageId + "', topic='" + topicName +
                   "', offset=" + offset + ", payload=" + payload + "}";
        }
    }

    @FunctionalInterface
    public interface MessageFilter {
        boolean matches(Message<?> message);

        static MessageFilter acceptAll() {
            return msg -> true;
        }

        static MessageFilter headerEquals(String key, String expectedValue) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(expectedValue, "expectedValue");
            return msg -> expectedValue.equals(msg.getHeaders().get(key));
        }

        default MessageFilter and(MessageFilter other) {
            Objects.requireNonNull(other, "other");
            return msg -> this.matches(msg) && other.matches(msg);
        }
    }

    public interface Subscriber {
        String getId();
        void onMessage(Message<?> message) throws Exception;
    }

    public static final class DeliveryPolicy {
        private final int maxRetries;
        private final long retryBackoffMs;

        public DeliveryPolicy(int maxRetries, long retryBackoffMs) {
            if (maxRetries < 0) throw new IllegalArgumentException("maxRetries >= 0 required");
            if (retryBackoffMs < 0) throw new IllegalArgumentException("retryBackoffMs >= 0 required");
            this.maxRetries = maxRetries;
            this.retryBackoffMs = retryBackoffMs;
        }

        public static DeliveryPolicy defaultPolicy() {
            return new DeliveryPolicy(2, 0L);
        }

        public int getMaxRetries() { return maxRetries; }
        public long getRetryBackoffMs() { return retryBackoffMs; }
    }

    public static final class DeadLetterRecord {
        private final String topicName;
        private final String subscriberId;
        private final Message<?> message;
        private final String errorMessage;
        private final int attempts;
        private final Instant failedAt;

        public DeadLetterRecord(String topicName, String subscriberId, Message<?> message,
                                String errorMessage, int attempts, Instant failedAt) {
            this.topicName = topicName;
            this.subscriberId = subscriberId;
            this.message = message;
            this.errorMessage = errorMessage;
            this.attempts = attempts;
            this.failedAt = failedAt;
        }

        public String getTopicName() { return topicName; }
        public String getSubscriberId() { return subscriberId; }
        public Message<?> getMessage() { return message; }
        public String getErrorMessage() { return errorMessage; }
        public int getAttempts() { return attempts; }
        public Instant getFailedAt() { return failedAt; }
    }

    @FunctionalInterface
    public interface DeadLetterHandler {
        void onDeadLetter(DeadLetterRecord record);
    }

    // ========================= Per-Subscriber Isolated Mailbox =========================

    public static final class SubscriberRegistration {
        private final String topicName;
        private final Subscriber subscriber;
        private final MessageFilter filter;
        private final DispatchMode dispatchMode;
        private final DeliveryPolicy deliveryPolicy;
        private final ExecutorService executor;
        private final DeadLetterHandler deadLetterHandler;

        private final ConcurrentLinkedQueue<Message<?>> mailbox = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean draining = new AtomicBoolean(false);
        private final AtomicBoolean active = new AtomicBoolean(true);
        private final ReentrantLock deliveryLock = new ReentrantLock();

        private final AtomicLong lastDeliveredOffset = new AtomicLong(-1L);
        private final AtomicLong deliveredCount = new AtomicLong(0L);
        private final AtomicLong failedCount = new AtomicLong(0L);

        SubscriberRegistration(String topicName,
                               Subscriber subscriber,
                               MessageFilter filter,
                               DispatchMode dispatchMode,
                               DeliveryPolicy deliveryPolicy,
                               ExecutorService executor,
                               DeadLetterHandler deadLetterHandler) {
            this.topicName = topicName;
            this.subscriber = subscriber;
            this.filter = filter == null ? MessageFilter.acceptAll() : filter;
            this.dispatchMode = dispatchMode == null ? DispatchMode.ASYNC_ISOLATED : dispatchMode;
            this.deliveryPolicy = deliveryPolicy == null ? DeliveryPolicy.defaultPolicy() : deliveryPolicy;
            this.executor = executor;
            this.deadLetterHandler = deadLetterHandler;
        }

        void dispatch(Message<?> message) {
            if (!active.get()) {
                return;
            }
            if (!filter.matches(message)) {
                return;
            }
            if (dispatchMode == DispatchMode.SYNC) {
                deliverWithRetry(message);
                return;
            }
            mailbox.offer(message);
            scheduleDrain();
        }

        private void scheduleDrain() {
            if (!active.get()) {
                return;
            }
            if (draining.compareAndSet(false, true)) {
                try {
                    executor.execute(this::drainMailbox);
                } catch (RejectedExecutionException ex) {
                    draining.set(false);
                    if (!active.get()) {
                        return;
                    }
                    throw ex;
                }
            }
        }

        private void drainMailbox() {
            try {
                while (active.get()) {
                    Message<?> next = mailbox.poll();
                    if (next == null) {
                        break;
                    }
                    deliverWithRetry(next);
                }
            } finally {
                draining.set(false);
                if (active.get() && !mailbox.isEmpty()) {
                    scheduleDrain();
                }
            }
        }

        private void deliverWithRetry(Message<?> message) {
            deliveryLock.lock();
            try {
                if (!active.get()) {
                    return;
                }
                int maxAttempts = deliveryPolicy.getMaxRetries() + 1;
                Throwable lastError = null;
                for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                    try {
                        subscriber.onMessage(message);
                        lastDeliveredOffset.accumulateAndGet(message.getOffset(), Math::max);
                        deliveredCount.incrementAndGet();
                        return;
                    } catch (Throwable t) {
                        lastError = t;
                        if (attempt < maxAttempts && deliveryPolicy.getRetryBackoffMs() > 0) {
                            try {
                                Thread.sleep(deliveryPolicy.getRetryBackoffMs());
                            } catch (InterruptedException ie) {
                                Thread.currentThread().interrupt();
                                break;
                            }
                        }
                    }
                }
                failedCount.incrementAndGet();
                DeadLetterRecord record = new DeadLetterRecord(
                        topicName,
                        subscriber.getId(),
                        message,
                        lastError != null ? lastError.getMessage() : "Unknown failure",
                        maxAttempts,
                        Instant.now()
                );
                deadLetterHandler.onDeadLetter(record);
            } finally {
                deliveryLock.unlock();
            }
        }

        void deactivate() {
            active.set(false);
            mailbox.clear();
        }

        public String getSubscriberId() { return subscriber.getId(); }
        public long getLastDeliveredOffset() { return lastDeliveredOffset.get(); }
        public long getDeliveredCount() { return deliveredCount.get(); }
        public long getFailedCount() { return failedCount.get(); }
        public boolean isActive() { return active.get(); }
        public int getPendingQueueSize() { return mailbox.size(); }
    }

    // ========================= Topic =========================

    public static final class Topic {
        private final String name;
        private final int maxRetainedMessages;
        private final AtomicLong nextOffset = new AtomicLong(0L);
        private final ConcurrentHashMap<String, SubscriberRegistration> subscribers = new ConcurrentHashMap<>();
        private final List<Message<?>> retainedLog = new ArrayList<>();
        private final ReentrantLock publishLock = new ReentrantLock();

        public Topic(String name, int maxRetainedMessages) {
            this.name = Objects.requireNonNull(name, "name");
            if (maxRetainedMessages <= 0) {
                throw new IllegalArgumentException("maxRetainedMessages must be > 0");
            }
            this.maxRetainedMessages = maxRetainedMessages;
        }

        public String getName() { return name; }

        /**
         * Assigns monotonic offset and appends to retained log atomically so that
         * message offsets in the log and subscriber mailboxes are strictly ordered.
         */
        <T> Message<T> publish(T payload, Map<String, String> headers) {
            publishLock.lock();
            try {
                long offset = nextOffset.getAndIncrement();
                Message<T> msg = new Message<>(
                        UUID.randomUUID().toString(),
                        name,
                        payload,
                        headers,
                        Instant.now(),
                        offset
                );
                retainedLog.add(msg);
                if (retainedLog.size() > maxRetainedMessages) {
                    retainedLog.remove(0);
                }
                for (SubscriberRegistration reg : subscribers.values()) {
                    reg.dispatch(msg);
                }
                return msg;
            } finally {
                publishLock.unlock();
            }
        }

        void addSubscriber(SubscriberRegistration reg, long replayFromOffset) {
            publishLock.lock();
            try {
                if (subscribers.putIfAbsent(reg.getSubscriberId(), reg) != null) {
                    throw new DuplicateSubscriberException(name, reg.getSubscriberId());
                }
                if (replayFromOffset >= 0) {
                    for (Message<?> msg : retainedLog) {
                        if (msg.getOffset() >= replayFromOffset) {
                            reg.dispatch(msg);
                        }
                    }
                }
            } finally {
                publishLock.unlock();
            }
        }

        boolean removeSubscriber(String subscriberId) {
            SubscriberRegistration removed = subscribers.remove(subscriberId);
            if (removed != null) {
                removed.deactivate();
                return true;
            }
            return false;
        }

        void replay(String subscriberId, long fromOffset) {
            publishLock.lock();
            try {
                SubscriberRegistration reg = subscribers.get(subscriberId);
                if (reg == null) {
                    throw new PubSubException("Subscriber '" + subscriberId + "' not found on topic '" + name + "'");
                }
                for (Message<?> msg : retainedLog) {
                    if (msg.getOffset() >= fromOffset) {
                        reg.dispatch(msg);
                    }
                }
            } finally {
                publishLock.unlock();
            }
        }

        void deactivateAll() {
            for (SubscriberRegistration reg : subscribers.values()) {
                reg.deactivate();
            }
            subscribers.clear();
        }

        public int getSubscriberCount() { return subscribers.size(); }
        public long getCurrentOffset() { return nextOffset.get(); }
    }

    // ========================= PubSubBroker =========================

    public static final class PubSubBroker implements AutoCloseable {
        private final ConcurrentHashMap<String, Topic> topics = new ConcurrentHashMap<>();
        private final CopyOnWriteArrayList<DeadLetterRecord> deadLetterQueue = new CopyOnWriteArrayList<>();
        private final ExecutorService dispatchExecutor;
        private final boolean ownsExecutor;
        private final int defaultRetentionSize;
        private final AtomicBoolean shutdown = new AtomicBoolean(false);

        public PubSubBroker() {
            this(Executors.newVirtualThreadPerTaskExecutor(), true, 10_000);
        }

        public PubSubBroker(ExecutorService customExecutor, boolean ownsExecutor, int defaultRetentionSize) {
            this.dispatchExecutor = Objects.requireNonNull(customExecutor, "customExecutor");
            this.ownsExecutor = ownsExecutor;
            this.defaultRetentionSize = defaultRetentionSize;
        }

        public Topic createTopic(String topicName) {
            ensureRunning();
            Objects.requireNonNull(topicName, "topicName");
            Topic created = new Topic(topicName, defaultRetentionSize);
            if (topics.putIfAbsent(topicName, created) != null) {
                throw new TopicAlreadyExistsException(topicName);
            }
            return created;
        }

        public Topic getOrCreateTopic(String topicName) {
            ensureRunning();
            Objects.requireNonNull(topicName, "topicName");
            return topics.computeIfAbsent(topicName, name -> new Topic(name, defaultRetentionSize));
        }

        public boolean deleteTopic(String topicName) {
            Topic removed = topics.remove(topicName);
            if (removed != null) {
                removed.deactivateAll();
                return true;
            }
            return false;
        }

        public Topic getTopic(String topicName) {
            Topic topic = topics.get(topicName);
            if (topic == null) {
                throw new TopicNotFoundException(topicName);
            }
            return topic;
        }

        public SubscriberRegistration subscribe(String topicName, Subscriber subscriber) {
            return subscribe(topicName, subscriber, MessageFilter.acceptAll(),
                    DispatchMode.ASYNC_ISOLATED, DeliveryPolicy.defaultPolicy(), -1L);
        }

        public SubscriberRegistration subscribe(String topicName,
                                              Subscriber subscriber,
                                              MessageFilter filter,
                                              DispatchMode mode,
                                              DeliveryPolicy policy,
                                              long replayFromOffset) {
            ensureRunning();
            Objects.requireNonNull(subscriber, "subscriber");
            Topic topic = getTopic(topicName);
            SubscriberRegistration reg = new SubscriberRegistration(
                    topicName,
                    subscriber,
                    filter,
                    mode,
                    policy,
                    dispatchExecutor,
                    deadLetterQueue::add
            );
            topic.addSubscriber(reg, replayFromOffset);
            return reg;
        }

        public boolean unsubscribe(String topicName, String subscriberId) {
            Topic topic = getTopic(topicName);
            return topic.removeSubscriber(subscriberId);
        }

        public <T> Message<T> publish(String topicName, T payload) {
            return publish(topicName, payload, Map.of());
        }

        public <T> Message<T> publish(String topicName, T payload, Map<String, String> headers) {
            ensureRunning();
            Topic topic = getTopic(topicName);
            return topic.publish(payload, headers);
        }

        public void replay(String topicName, String subscriberId, long fromOffset) {
            ensureRunning();
            Topic topic = getTopic(topicName);
            topic.replay(subscriberId, fromOffset);
        }

        public List<DeadLetterRecord> getDeadLetters() {
            return Collections.unmodifiableList(new ArrayList<>(deadLetterQueue));
        }

        /**
         * Gracefully stops accepting new publishes, allows queued mailboxes to drain
         * within the given timeout, then deactivates remaining subscriptions.
         */
        public boolean shutdown(long timeout, TimeUnit unit) throws InterruptedException {
            if (!shutdown.compareAndSet(false, true)) {
                return true;
            }
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            // Wait for already-queued messages in active mailboxes to drain before stopping executor
            while (System.nanoTime() < deadlineNanos) {
                boolean anyPending = false;
                for (Topic topic : topics.values()) {
                    for (SubscriberRegistration reg : topic.subscribers.values()) {
                        if (reg.getPendingQueueSize() > 0 || reg.draining.get()) {
                            anyPending = true;
                            break;
                        }
                    }
                    if (anyPending) break;
                }
                if (!anyPending) break;
                Thread.sleep(5L);
            }
            for (Topic topic : topics.values()) {
                topic.deactivateAll();
            }
            if (ownsExecutor) {
                dispatchExecutor.shutdown();
                long remainingNanos = Math.max(1L, deadlineNanos - System.nanoTime());
                boolean terminated = dispatchExecutor.awaitTermination(remainingNanos, TimeUnit.NANOSECONDS);
                if (!terminated) {
                    dispatchExecutor.shutdownNow();
                }
                return terminated;
            }
            return true;
        }

        @Override
        public void close() {
            try {
                shutdown(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void ensureRunning() {
            if (shutdown.get()) {
                throw new BrokerShutdownException("PubSubBroker is shut down");
            }
        }
    }

    // ========================= Self-Test Suite =========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAILED: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Running PubSubFramework tests...");
        testHappyPathSyncAndAsync();
        testMessageFiltering();
        testSlowSubscriberDoesNotBlockFastSubscriber();
        testErrorIsolationAndDeadLetterQueue();
        testReplayAndUnsubscribe();
        testGracefulShutdown();
        testConcurrentPublishersAndSubscribers();
        System.out.println("ALL PubSubFramework TESTS PASSED!");
    }

    private static void testHappyPathSyncAndAsync() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("orders");

            List<String> syncReceived = Collections.synchronizedList(new ArrayList<>());
            CountDownLatch asyncLatch = new CountDownLatch(3);
            List<Long> asyncOffsets = Collections.synchronizedList(new ArrayList<>());

            broker.subscribe("orders", new Subscriber() {
                @Override public String getId() { return "sync-audit"; }
                @Override public void onMessage(Message<?> msg) {
                    syncReceived.add((String) msg.getPayload());
                }
            }, MessageFilter.acceptAll(), DispatchMode.SYNC, DeliveryPolicy.defaultPolicy(), -1L);

            broker.subscribe("orders", new Subscriber() {
                @Override public String getId() { return "async-email"; }
                @Override public void onMessage(Message<?> msg) {
                    asyncOffsets.add(msg.getOffset());
                    asyncLatch.countDown();
                }
            });

            broker.publish("orders", "order-1");
            broker.publish("orders", "order-2");
            broker.publish("orders", "order-3");

            check(syncReceived.equals(List.of("order-1", "order-2", "order-3")),
                    "Sync subscriber should receive all 3 messages immediately");
            check(asyncLatch.await(3, TimeUnit.SECONDS), "Async subscriber should receive all 3 messages");
            check(asyncOffsets.equals(List.of(0L, 1L, 2L)), "Async offsets must be strictly ordered");
        }
    }

    private static void testMessageFiltering() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("events");
            CountDownLatch latch = new CountDownLatch(2);
            List<String> highPriority = Collections.synchronizedList(new ArrayList<>());

            broker.subscribe("events", new Subscriber() {
                @Override public String getId() { return "priority-sub"; }
                @Override public void onMessage(Message<?> msg) {
                    highPriority.add((String) msg.getPayload());
                    latch.countDown();
                }
            }, MessageFilter.headerEquals("priority", "HIGH"), DispatchMode.ASYNC_ISOLATED,
                    DeliveryPolicy.defaultPolicy(), -1L);

            broker.publish("events", "low-1", Map.of("priority", "LOW"));
            broker.publish("events", "high-1", Map.of("priority", "HIGH"));
            broker.publish("events", "low-2", Map.of("priority", "LOW"));
            broker.publish("events", "high-2", Map.of("priority", "HIGH"));

            check(latch.await(3, TimeUnit.SECONDS), "Filtered subscriber should receive 2 HIGH events");
            check(highPriority.equals(List.of("high-1", "high-2")), "Only HIGH priority payloads expected");
        }
    }

    private static void testSlowSubscriberDoesNotBlockFastSubscriber() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("telemetry");
            int messageCount = 15;
            CountDownLatch fastLatch = new CountDownLatch(messageCount);
            CountDownLatch slowLatch = new CountDownLatch(messageCount);
            AtomicLong fastCompletedAt = new AtomicLong();
            AtomicLong slowCompletedAt = new AtomicLong();

            broker.subscribe("telemetry", new Subscriber() {
                @Override public String getId() { return "slow-sub"; }
                @Override public void onMessage(Message<?> msg) throws Exception {
                    Thread.sleep(40L); // 15 * 40ms = ~600ms total
                    slowLatch.countDown();
                    if (slowLatch.getCount() == 0) {
                        slowCompletedAt.set(System.nanoTime());
                    }
                }
            });

            broker.subscribe("telemetry", new Subscriber() {
                @Override public String getId() { return "fast-sub"; }
                @Override public void onMessage(Message<?> msg) {
                    fastLatch.countDown();
                    if (fastLatch.getCount() == 0) {
                        fastCompletedAt.set(System.nanoTime());
                    }
                }
            });

            long start = System.nanoTime();
            for (int i = 0; i < messageCount; i++) {
                broker.publish("telemetry", "tick-" + i);
            }

            check(fastLatch.await(1, TimeUnit.SECONDS), "Fast subscriber should finish quickly");
            long fastElapsedMs = TimeUnit.NANOSECONDS.toMillis(fastCompletedAt.get() - start);
            check(fastElapsedMs < 250, "Fast subscriber took too long (" + fastElapsedMs + "ms), blocked by slow subscriber");
            check(slowLatch.await(5, TimeUnit.SECONDS), "Slow subscriber should eventually complete");
            check(fastCompletedAt.get() < slowCompletedAt.get(), "Fast subscriber must finish before slow subscriber");
        }
    }

    private static void testErrorIsolationAndDeadLetterQueue() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("payments");
            CountDownLatch healthyLatch = new CountDownLatch(2);
            CountDownLatch failingAttemptLatch = new CountDownLatch(6); // 2 msgs * (1 + 2 retries)
            List<String> healthyMsgs = Collections.synchronizedList(new ArrayList<>());

            SubscriberRegistration badReg = broker.subscribe("payments", new Subscriber() {
                @Override public String getId() { return "flaky-sub"; }
                @Override public void onMessage(Message<?> msg) {
                    failingAttemptLatch.countDown();
                    throw new IllegalStateException("Downstream DB down");
                }
            }, MessageFilter.acceptAll(), DispatchMode.ASYNC_ISOLATED, new DeliveryPolicy(2, 0L), -1L);

            SubscriberRegistration goodReg = broker.subscribe("payments", new Subscriber() {
                @Override public String getId() { return "healthy-sub"; }
                @Override public void onMessage(Message<?> msg) {
                    healthyMsgs.add((String) msg.getPayload());
                    healthyLatch.countDown();
                }
            });

            broker.publish("payments", "pay-1");
            broker.publish("payments", "pay-2");

            check(healthyLatch.await(3, TimeUnit.SECONDS), "Healthy subscriber must not be impacted");
            check(failingAttemptLatch.await(3, TimeUnit.SECONDS), "Failing subscriber should retry maxRetries times");
            // Wait briefly for DLQ write after final retry
            long deadline = System.currentTimeMillis() + 2000;
            while (broker.getDeadLetters().size() < 2 && System.currentTimeMillis() < deadline) {
                Thread.sleep(5);
            }
            check(healthyMsgs.equals(List.of("pay-1", "pay-2")), "Healthy subscriber got both messages");
            check(broker.getDeadLetters().size() == 2, "DLQ should hold 2 dead letters");
            check(badReg.getFailedCount() == 2 && goodReg.getDeliveredCount() == 2,
                    "Metrics must isolate failed vs delivered counts");
        }
    }

    private static void testReplayAndUnsubscribe() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("logs");
            broker.publish("logs", "log-0");
            broker.publish("logs", "log-1");
            broker.publish("logs", "log-2");

            CountDownLatch replayLatch = new CountDownLatch(2);
            List<String> replayed = Collections.synchronizedList(new ArrayList<>());
            broker.subscribe("logs", new Subscriber() {
                @Override public String getId() { return "replay-sub"; }
                @Override public void onMessage(Message<?> msg) {
                    replayed.add((String) msg.getPayload());
                    replayLatch.countDown();
                }
            }, MessageFilter.acceptAll(), DispatchMode.ASYNC_ISOLATED, DeliveryPolicy.defaultPolicy(), 1L);

            check(replayLatch.await(3, TimeUnit.SECONDS), "Should replay offsets >= 1");
            check(replayed.equals(List.of("log-1", "log-2")), "Replayed messages mismatch: " + replayed);

            check(broker.unsubscribe("logs", "replay-sub"), "Unsubscribe should return true");
            broker.publish("logs", "log-3");
            Thread.sleep(50);
            check(replayed.size() == 2, "Unsubscribed subscriber must not receive log-3");

            boolean missingTopicThrew = false;
            try {
                broker.publish("unknown", "x");
            } catch (TopicNotFoundException expected) {
                missingTopicThrew = true;
            }
            check(missingTopicThrew, "Publishing to missing topic must throw TopicNotFoundException");
        }
    }

    private static void testGracefulShutdown() throws Exception {
        PubSubBroker broker = new PubSubBroker();
        broker.createTopic("jobs");
        AtomicInteger processed = new AtomicInteger(0);

        broker.subscribe("jobs", new Subscriber() {
            @Override public String getId() { return "worker"; }
            @Override public void onMessage(Message<?> msg) throws Exception {
                Thread.sleep(15L);
                processed.incrementAndGet();
            }
        });

        for (int i = 0; i < 10; i++) {
            broker.publish("jobs", "job-" + i);
        }

        boolean clean = broker.shutdown(5, TimeUnit.SECONDS);
        check(clean, "Broker should terminate cleanly within timeout");
        check(processed.get() == 10, "All 10 queued messages must drain before shutdown completes, got " + processed.get());

        boolean rejectedAfterShutdown = false;
        try {
            broker.publish("jobs", "late-job");
        } catch (BrokerShutdownException expected) {
            rejectedAfterShutdown = true;
        }
        check(rejectedAfterShutdown, "Publish after shutdown must throw BrokerShutdownException");
    }

    private static void testConcurrentPublishersAndSubscribers() throws Exception {
        try (PubSubBroker broker = new PubSubBroker()) {
            broker.createTopic("stream");
            int publishers = 8;
            int msgsPerPublisher = 100;
            int totalMessages = publishers * msgsPerPublisher;

            CountDownLatch sub1Latch = new CountDownLatch(totalMessages);
            CountDownLatch sub2Latch = new CountDownLatch(totalMessages);
            List<Long> sub1Offsets = Collections.synchronizedList(new ArrayList<>(totalMessages));
            List<Long> sub2Offsets = Collections.synchronizedList(new ArrayList<>(totalMessages));

            broker.subscribe("stream", new Subscriber() {
                @Override public String getId() { return "consumer-1"; }
                @Override public void onMessage(Message<?> msg) {
                    sub1Offsets.add(msg.getOffset());
                    sub1Latch.countDown();
                }
            });
            broker.subscribe("stream", new Subscriber() {
                @Override public String getId() { return "consumer-2"; }
                @Override public void onMessage(Message<?> msg) {
                    sub2Offsets.add(msg.getOffset());
                    sub2Latch.countDown();
                }
            });

            ExecutorService pubPool = Executors.newFixedThreadPool(publishers);
            CountDownLatch startGate = new CountDownLatch(1);
            CountDownLatch doneGate = new CountDownLatch(publishers);
            for (int p = 0; p < publishers; p++) {
                final int pid = p;
                pubPool.submit(() -> {
                    try {
                        startGate.await();
                        for (int m = 0; m < msgsPerPublisher; m++) {
                            broker.publish("stream", "p" + pid + "-" + m);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        doneGate.countDown();
                    }
                });
            }
            startGate.countDown();
            check(doneGate.await(10, TimeUnit.SECONDS), "Publishers should finish");
            pubPool.shutdown();

            check(sub1Latch.await(10, TimeUnit.SECONDS), "Consumer 1 should receive all 800 messages");
            check(sub2Latch.await(10, TimeUnit.SECONDS), "Consumer 2 should receive all 800 messages");
            check(sub1Offsets.size() == totalMessages && sub2Offsets.size() == totalMessages,
                    "Exact message count expected");

            for (int i = 0; i < totalMessages; i++) {
                check(sub1Offsets.get(i) == i, "Consumer 1 offset order broken at " + i);
                check(sub2Offsets.get(i) == i, "Consumer 2 offset order broken at " + i);
            }
        }
    }
}
