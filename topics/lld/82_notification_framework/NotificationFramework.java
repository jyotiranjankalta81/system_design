import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Low-Level Design #82: Thread-Safe Multi-Channel Notification Framework.
 *
 * <p>Key Patterns & Components:
 * <ul>
 *   <li>Strategy + Factory: NotificationChannelSender (Email, SMS, Push, Slack) + ChannelSenderFactory.</li>
 *   <li>Decorator: RetryingChannelSender adding exponential backoff retry around any sender.</li>
 *   <li>Observer: NotificationObserver for delivery, retry, DLQ, skip, and deduplication telemetry.</li>
 *   <li>Priority Async Dispatch: PriorityBlockingQueue ordered by NotificationPriority + FIFO sequence.</li>
 *   <li>Idempotency Deduplication: Atomic ConcurrentHashMap registration by idempotencyKey.</li>
 *   <li>Dead Letter Queue (DLQ): Captures permanent & retry-exhausted failures with reprocessing support.</li>
 * </ul>
 */
public class NotificationFramework {

    // =========================================================================
    // 1. Enums & Custom Exceptions
    // =========================================================================

    public enum NotificationChannel {
        EMAIL, SMS, PUSH, SLACK
    }

    public enum NotificationPriority {
        CRITICAL(1),
        HIGH(2),
        NORMAL(3),
        LOW(4);

        private final int rank;

        NotificationPriority(int rank) {
            this.rank = rank;
        }

        public int rank() {
            return rank;
        }
    }

    public enum DeliveryStatus {
        PENDING,
        DISPATCHING,
        DELIVERED,
        RETRY_SCHEDULED,
        DEAD_LETTERED,
        SKIPPED_OPT_OUT,
        DEDUPLICATED
    }

    public static class TransientDeliveryException extends Exception {
        public TransientDeliveryException(String message) {
            super(message);
        }

        public TransientDeliveryException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static class PermanentDeliveryException extends Exception {
        public PermanentDeliveryException(String message) {
            super(message);
        }

        public PermanentDeliveryException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static class TemplateRenderException extends RuntimeException {
        public TemplateRenderException(String message) {
            super(message);
        }
    }

    // =========================================================================
    // 2. Domain Models: Preferences, Templates, Requests, Receipts, DLQ Entry
    // =========================================================================

    public static final class UserPreferences {
        private final String userId;
        private final boolean globalOptOut;
        private final Set<NotificationChannel> enabledChannels;
        private final Map<NotificationChannel, String> contacts;

        public UserPreferences(
                String userId,
                boolean globalOptOut,
                Set<NotificationChannel> enabledChannels,
                Map<NotificationChannel, String> contacts) {
            this.userId = Objects.requireNonNull(userId, "userId");
            this.globalOptOut = globalOptOut;
            this.enabledChannels = (enabledChannels == null || enabledChannels.isEmpty())
                    ? Collections.emptySet()
                    : Collections.unmodifiableSet(EnumSet.copyOf(enabledChannels));
            EnumMap<NotificationChannel, String> copy = new EnumMap<>(NotificationChannel.class);
            if (contacts != null) {
                copy.putAll(contacts);
            }
            this.contacts = Collections.unmodifiableMap(copy);
        }

        public String userId() { return userId; }
        public boolean globalOptOut() { return globalOptOut; }

        public boolean isChannelAllowed(NotificationChannel channel) {
            return !globalOptOut && enabledChannels.contains(channel) && contacts.containsKey(channel);
        }

        public String contactFor(NotificationChannel channel) {
            return contacts.get(channel);
        }
    }

    public static final class UserPreferencesRepository {
        private final ConcurrentHashMap<String, UserPreferences> store = new ConcurrentHashMap<>();

        public void save(UserPreferences prefs) {
            Objects.requireNonNull(prefs, "prefs");
            store.put(prefs.userId(), prefs);
        }

        public UserPreferences find(String userId) {
            return store.get(userId);
        }
    }

    public static final class NotificationTemplate {
        private final String templateId;
        private final NotificationChannel channel;
        private final String subjectTemplate;
        private final String bodyTemplate;

        public NotificationTemplate(
                String templateId,
                NotificationChannel channel,
                String subjectTemplate,
                String bodyTemplate) {
            this.templateId = Objects.requireNonNull(templateId, "templateId");
            this.channel = Objects.requireNonNull(channel, "channel");
            this.subjectTemplate = Objects.requireNonNull(subjectTemplate, "subjectTemplate");
            this.bodyTemplate = Objects.requireNonNull(bodyTemplate, "bodyTemplate");
        }

        public String templateId() { return templateId; }
        public NotificationChannel channel() { return channel; }
        public String subjectTemplate() { return subjectTemplate; }
        public String bodyTemplate() { return bodyTemplate; }
    }

    public static final class TemplateEngine {
        private static final Pattern PLACEHOLDER = Pattern.compile("\\{\\{\\s*([a-zA-Z0-9_.-]+)\\s*}}");
        private final ConcurrentHashMap<String, NotificationTemplate> templates = new ConcurrentHashMap<>();

        public void register(NotificationTemplate template) {
            Objects.requireNonNull(template, "template");
            templates.put(key(template.templateId(), template.channel()), template);
        }

        public RenderedNotification render(
                NotificationRequest request,
                String recipientContact) {
            NotificationTemplate template = templates.get(key(request.templateId(), request.channel()));
            if (template == null) {
                throw new TemplateRenderException(
                        "Template not found: " + request.templateId() + " for channel " + request.channel());
            }
            String subject = substitute(template.subjectTemplate(), request.variables());
            String body = substitute(template.bodyTemplate(), request.variables());
            return new RenderedNotification(
                    request.requestId(),
                    request.userId(),
                    request.channel(),
                    recipientContact,
                    subject,
                    body);
        }

        private static String key(String templateId, NotificationChannel channel) {
            return templateId + "::" + channel.name();
        }

        private static String substitute(String raw, Map<String, String> vars) {
            Matcher matcher = PLACEHOLDER.matcher(raw);
            StringBuilder out = new StringBuilder(raw.length() + 16);
            while (matcher.find()) {
                String varName = matcher.group(1);
                String val = vars.get(varName);
                if (val == null) {
                    throw new TemplateRenderException("Missing template variable: " + varName);
                }
                matcher.appendReplacement(out, Matcher.quoteReplacement(val));
            }
            matcher.appendTail(out);
            return out.toString();
        }
    }

    public static final class NotificationRequest {
        private final String requestId;
        private final String idempotencyKey;
        private final String userId;
        private final NotificationChannel channel;
        private final NotificationPriority priority;
        private final String templateId;
        private final Map<String, String> variables;
        private final Instant createdAt;

        public NotificationRequest(
                String idempotencyKey,
                String userId,
                NotificationChannel channel,
                NotificationPriority priority,
                String templateId,
                Map<String, String> variables) {
            this.requestId = UUID.randomUUID().toString();
            this.idempotencyKey = (idempotencyKey == null || idempotencyKey.isBlank())
                    ? this.requestId
                    : idempotencyKey;
            this.userId = Objects.requireNonNull(userId, "userId");
            this.channel = Objects.requireNonNull(channel, "channel");
            this.priority = Objects.requireNonNull(priority, "priority");
            this.templateId = Objects.requireNonNull(templateId, "templateId");
            this.variables = (variables == null || variables.isEmpty())
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new HashMap<>(variables));
            this.createdAt = Instant.now();
        }

        public String requestId() { return requestId; }
        public String idempotencyKey() { return idempotencyKey; }
        public String userId() { return userId; }
        public NotificationChannel channel() { return channel; }
        public NotificationPriority priority() { return priority; }
        public String templateId() { return templateId; }
        public Map<String, String> variables() { return variables; }
        public Instant createdAt() { return createdAt; }
    }

    public static final class RenderedNotification {
        private final String requestId;
        private final String userId;
        private final NotificationChannel channel;
        private final String recipientContact;
        private final String subject;
        private final String body;

        public RenderedNotification(
                String requestId,
                String userId,
                NotificationChannel channel,
                String recipientContact,
                String subject,
                String body) {
            this.requestId = requestId;
            this.userId = userId;
            this.channel = channel;
            this.recipientContact = recipientContact;
            this.subject = subject;
            this.body = body;
        }

        public String requestId() { return requestId; }
        public String userId() { return userId; }
        public NotificationChannel channel() { return channel; }
        public String recipientContact() { return recipientContact; }
        public String subject() { return subject; }
        public String body() { return body; }
    }

    public static final class DeliveryReceipt {
        private final String requestId;
        private final String idempotencyKey;
        private final NotificationChannel channel;
        private final DeliveryStatus status;
        private final int attempts;
        private final String errorMessage;
        private final Instant completedAt;

        public DeliveryReceipt(
                String requestId,
                String idempotencyKey,
                NotificationChannel channel,
                DeliveryStatus status,
                int attempts,
                String errorMessage) {
            this.requestId = requestId;
            this.idempotencyKey = idempotencyKey;
            this.channel = channel;
            this.status = status;
            this.attempts = attempts;
            this.errorMessage = errorMessage;
            this.completedAt = Instant.now();
        }

        public String requestId() { return requestId; }
        public String idempotencyKey() { return idempotencyKey; }
        public NotificationChannel channel() { return channel; }
        public DeliveryStatus status() { return status; }
        public int attempts() { return attempts; }
        public String errorMessage() { return errorMessage; }
        public Instant completedAt() { return completedAt; }
    }

    public static final class DeadLetterEntry {
        private final NotificationRequest request;
        private final String failureReason;
        private final int attempts;
        private final Instant deadLetteredAt;

        public DeadLetterEntry(NotificationRequest request, String failureReason, int attempts) {
            this.request = Objects.requireNonNull(request, "request");
            this.failureReason = Objects.requireNonNull(failureReason, "failureReason");
            this.attempts = attempts;
            this.deadLetteredAt = Instant.now();
        }

        public NotificationRequest request() { return request; }
        public String failureReason() { return failureReason; }
        public int attempts() { return attempts; }
        public Instant deadLetteredAt() { return deadLetteredAt; }
    }

    // =========================================================================
    // 3. Observer Pattern: NotificationObserver
    // =========================================================================

    public interface NotificationObserver {
        default void onDelivered(NotificationRequest req, DeliveryReceipt receipt) {}
        default void onRetry(NotificationRequest req, int attempt, long delayMs, Throwable error) {}
        default void onDeadLettered(DeadLetterEntry entry) {}
        default void onSkipped(NotificationRequest req, String reason) {}
        default void onDeduplicated(NotificationRequest req) {}
    }

    // =========================================================================
    // 4. Strategy + Factory + Decorator: Channel Senders & Retry Policy
    // =========================================================================

    @FunctionalInterface
    public interface ChannelTransport {
        void transmit(RenderedNotification notification)
                throws TransientDeliveryException, PermanentDeliveryException;
    }

    public interface NotificationChannelSender {
        NotificationChannel channel();

        /**
         * @return number of attempts used on success.
         */
        int send(NotificationRequest request, RenderedNotification notification)
                throws TransientDeliveryException, PermanentDeliveryException;
    }

    public static class BaseChannelSender implements NotificationChannelSender {
        private final NotificationChannel channel;
        private final ChannelTransport transport;

        public BaseChannelSender(NotificationChannel channel, ChannelTransport transport) {
            this.channel = Objects.requireNonNull(channel, "channel");
            this.transport = Objects.requireNonNull(transport, "transport");
        }

        @Override
        public NotificationChannel channel() {
            return channel;
        }

        @Override
        public int send(NotificationRequest request, RenderedNotification notification)
                throws TransientDeliveryException, PermanentDeliveryException {
            transport.transmit(notification);
            return 1;
        }
    }

    public static final class EmailSender extends BaseChannelSender {
        public EmailSender(ChannelTransport transport) {
            super(NotificationChannel.EMAIL, transport);
        }
    }

    public static final class SmsSender extends BaseChannelSender {
        public SmsSender(ChannelTransport transport) {
            super(NotificationChannel.SMS, transport);
        }
    }

    public static final class PushSender extends BaseChannelSender {
        public PushSender(ChannelTransport transport) {
            super(NotificationChannel.PUSH, transport);
        }
    }

    public static final class SlackSender extends BaseChannelSender {
        public SlackSender(ChannelTransport transport) {
            super(NotificationChannel.SLACK, transport);
        }
    }

    @FunctionalInterface
    public interface Sleeper {
        void sleepMillis(long millis) throws InterruptedException;
    }

    public static final class ExponentialBackoffRetryPolicy {
        private final int maxAttempts;
        private final long baseDelayMs;
        private final long maxDelayMs;
        private final Sleeper sleeper;

        public ExponentialBackoffRetryPolicy(
                int maxAttempts,
                long baseDelayMs,
                long maxDelayMs,
                Sleeper sleeper) {
            if (maxAttempts <= 0) {
                throw new IllegalArgumentException("maxAttempts must be > 0");
            }
            if (baseDelayMs < 0 || maxDelayMs < baseDelayMs) {
                throw new IllegalArgumentException("Invalid delay bounds");
            }
            this.maxAttempts = maxAttempts;
            this.baseDelayMs = baseDelayMs;
            this.maxDelayMs = maxDelayMs;
            this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        }

        public int maxAttempts() { return maxAttempts; }

        public long computeDelayMs(int failedAttemptNumber) {
            long shift = Math.min(30, Math.max(0, failedAttemptNumber - 1));
            long exp = baseDelayMs * (1L << shift);
            return Math.min(maxDelayMs, exp);
        }

        public void backoff(long delayMs) throws InterruptedException {
            if (delayMs > 0) {
                sleeper.sleepMillis(delayMs);
            }
        }
    }

    /**
     * Decorator adding exponential backoff retry on TransientDeliveryException.
     */
    public static final class RetryingChannelSender implements NotificationChannelSender {
        private final NotificationChannelSender delegate;
        private final ExponentialBackoffRetryPolicy retryPolicy;
        private final List<NotificationObserver> observers;

        public RetryingChannelSender(
                NotificationChannelSender delegate,
                ExponentialBackoffRetryPolicy retryPolicy,
                List<NotificationObserver> observers) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            this.observers = Objects.requireNonNull(observers, "observers");
        }

        @Override
        public NotificationChannel channel() {
            return delegate.channel();
        }

        @Override
        public int send(NotificationRequest request, RenderedNotification notification)
                throws TransientDeliveryException, PermanentDeliveryException {
            int attempt = 0;
            while (true) {
                attempt++;
                try {
                    delegate.send(request, notification);
                    return attempt;
                } catch (PermanentDeliveryException permanent) {
                    throw new PermanentDeliveryExceptionWithAttempts(permanent, attempt);
                } catch (TransientDeliveryException transientEx) {
                    if (attempt >= retryPolicy.maxAttempts()) {
                        throw new TransientDeliveryExhaustedException(transientEx, attempt);
                    }
                    long delayMs = retryPolicy.computeDelayMs(attempt);
                    for (NotificationObserver observer : observers) {
                        observer.onRetry(request, attempt, delayMs, transientEx);
                    }
                    try {
                        retryPolicy.backoff(delayMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw new TransientDeliveryExhaustedException(
                                new TransientDeliveryException("Interrupted during retry backoff", ie),
                                attempt);
                    }
                }
            }
        }
    }

    private static final class PermanentDeliveryExceptionWithAttempts extends PermanentDeliveryException {
        final int attempts;

        PermanentDeliveryExceptionWithAttempts(PermanentDeliveryException cause, int attempts) {
            super(cause.getMessage(), cause);
            this.attempts = attempts;
        }
    }

    private static final class TransientDeliveryExhaustedException extends TransientDeliveryException {
        final int attempts;

        TransientDeliveryExhaustedException(TransientDeliveryException cause, int attempts) {
            super(cause.getMessage(), cause);
            this.attempts = attempts;
        }
    }

    public static final class ChannelSenderFactory {
        private final EnumMap<NotificationChannel, NotificationChannelSender> senders =
                new EnumMap<>(NotificationChannel.class);

        public void register(NotificationChannelSender sender) {
            Objects.requireNonNull(sender, "sender");
            senders.put(sender.channel(), sender);
        }

        public NotificationChannelSender getSender(NotificationChannel channel) {
            NotificationChannelSender sender = senders.get(channel);
            if (sender == null) {
                throw new IllegalArgumentException("No sender registered for channel: " + channel);
            }
            return sender;
        }
    }

    // =========================================================================
    // 5. Idempotency Store & Dead Letter Queue
    // =========================================================================

    public static final class IdempotencyStore {
        private final ConcurrentHashMap<String, CompletableFuture<DeliveryReceipt>> inflightOrDone =
                new ConcurrentHashMap<>();

        /**
         * Atomically registers an idempotencyKey.
         * @return true if this caller acquired ownership to dispatch; false if duplicate.
         */
        public boolean tryAcquire(String idempotencyKey, CompletableFuture<DeliveryReceipt> future) {
            return inflightOrDone.putIfAbsent(idempotencyKey, future) == null;
        }

        public void release(String idempotencyKey) {
            inflightOrDone.remove(idempotencyKey);
        }
    }

    public static final class DeadLetterQueue {
        private final ConcurrentLinkedDeque<DeadLetterEntry> entries = new ConcurrentLinkedDeque<>();

        public void enqueue(DeadLetterEntry entry) {
            entries.addLast(Objects.requireNonNull(entry, "entry"));
        }

        public List<DeadLetterEntry> snapshot() {
            return new ArrayList<>(entries);
        }

        public int size() {
            return entries.size();
        }

        public List<CompletableFuture<DeliveryReceipt>> reprocessAll(NotificationDispatcher dispatcher) {
            List<DeadLetterEntry> batch = new ArrayList<>();
            DeadLetterEntry entry;
            while ((entry = entries.pollFirst()) != null) {
                batch.add(entry);
            }
            List<CompletableFuture<DeliveryReceipt>> futures = new ArrayList<>(batch.size());
            for (DeadLetterEntry item : batch) {
                // Create fresh request with a new idempotency key for replay so DLQ replay isn't blocked
                NotificationRequest orig = item.request();
                NotificationRequest replay = new NotificationRequest(
                        orig.idempotencyKey() + "-replay-" + UUID.randomUUID(),
                        orig.userId(),
                        orig.channel(),
                        orig.priority(),
                        orig.templateId(),
                        orig.variables());
                futures.add(dispatcher.submit(replay));
            }
            return futures;
        }
    }

    // =========================================================================
    // 6. Priority Async NotificationDispatcher
    // =========================================================================

    public static final class NotificationDispatcher {
        private static final class PrioritizedTask implements Comparable<PrioritizedTask> {
            final NotificationRequest request;
            final CompletableFuture<DeliveryReceipt> future;
            final long sequence;

            PrioritizedTask(
                    NotificationRequest request,
                    CompletableFuture<DeliveryReceipt> future,
                    long sequence) {
                this.request = request;
                this.future = future;
                this.sequence = sequence;
            }

            @Override
            public int compareTo(PrioritizedTask other) {
                int cmp = Integer.compare(this.request.priority().rank(), other.request.priority().rank());
                if (cmp != 0) {
                    return cmp;
                }
                return Long.compare(this.sequence, other.sequence);
            }
        }

        private final PriorityBlockingQueue<PrioritizedTask> queue = new PriorityBlockingQueue<>();
        private final AtomicLong sequenceGenerator = new AtomicLong();
        private final UserPreferencesRepository preferencesRepo;
        private final TemplateEngine templateEngine;
        private final ChannelSenderFactory senderFactory;
        private final IdempotencyStore idempotencyStore;
        private final DeadLetterQueue dlq;
        private final CopyOnWriteArrayList<NotificationObserver> observers;
        private final List<Thread> workers;
        private final AtomicBoolean stopped = new AtomicBoolean(false);
        private final AtomicBoolean accepting = new AtomicBoolean(true);

        public NotificationDispatcher(
                int workerThreads,
                UserPreferencesRepository preferencesRepo,
                TemplateEngine templateEngine,
                ChannelSenderFactory senderFactory,
                IdempotencyStore idempotencyStore,
                DeadLetterQueue dlq,
                CopyOnWriteArrayList<NotificationObserver> observers) {
            if (workerThreads <= 0) {
                throw new IllegalArgumentException("workerThreads must be > 0");
            }
            this.preferencesRepo = Objects.requireNonNull(preferencesRepo, "preferencesRepo");
            this.templateEngine = Objects.requireNonNull(templateEngine, "templateEngine");
            this.senderFactory = Objects.requireNonNull(senderFactory, "senderFactory");
            this.idempotencyStore = Objects.requireNonNull(idempotencyStore, "idempotencyStore");
            this.dlq = Objects.requireNonNull(dlq, "dlq");
            this.observers = Objects.requireNonNull(observers, "observers");

            this.workers = new ArrayList<>(workerThreads);
            for (int i = 0; i < workerThreads; i++) {
                Thread worker = new Thread(this::workerLoop, "notif-worker-" + i);
                worker.setDaemon(true);
                worker.start();
                workers.add(worker);
            }
        }

        public CompletableFuture<DeliveryReceipt> submit(NotificationRequest request) {
            Objects.requireNonNull(request, "request");
            if (!accepting.get()) {
                throw new IllegalStateException("NotificationDispatcher is shutting down");
            }
            CompletableFuture<DeliveryReceipt> future = new CompletableFuture<>();
            if (!idempotencyStore.tryAcquire(request.idempotencyKey(), future)) {
                for (NotificationObserver observer : observers) {
                    observer.onDeduplicated(request);
                }
                DeliveryReceipt dupReceipt = new DeliveryReceipt(
                        request.requestId(),
                        request.idempotencyKey(),
                        request.channel(),
                        DeliveryStatus.DEDUPLICATED,
                        0,
                        "Duplicate idempotencyKey: " + request.idempotencyKey());
                future.complete(dupReceipt);
                return future;
            }

            queue.offer(new PrioritizedTask(request, future, sequenceGenerator.incrementAndGet()));
            return future;
        }

        private void workerLoop() {
            while (!stopped.get() || !queue.isEmpty()) {
                try {
                    PrioritizedTask task = queue.poll(50, TimeUnit.MILLISECONDS);
                    if (task != null) {
                        processTask(task);
                    } else if (!accepting.get() && queue.isEmpty()) {
                        break;
                    }
                } catch (InterruptedException e) {
                    if (stopped.get()) {
                        break;
                    }
                }
            }
        }

        private void processTask(PrioritizedTask task) {
            NotificationRequest req = task.request;
            try {
                // 1. Check user preferences & opt-out
                UserPreferences prefs = preferencesRepo.find(req.userId());
                if (prefs == null || !prefs.isChannelAllowed(req.channel())) {
                    String reason = (prefs == null)
                            ? "User preferences not found"
                            : (prefs.globalOptOut() ? "User globally opted out" : "Channel disabled or missing contact");
                    DeliveryReceipt skipped = new DeliveryReceipt(
                            req.requestId(),
                            req.idempotencyKey(),
                            req.channel(),
                            DeliveryStatus.SKIPPED_OPT_OUT,
                            0,
                            reason);
                    for (NotificationObserver observer : observers) {
                        observer.onSkipped(req, reason);
                    }
                    task.future.complete(skipped);
                    return;
                }

                // 2. Render template
                RenderedNotification rendered = templateEngine.render(req, prefs.contactFor(req.channel()));

                // 3. Dispatch through channel sender (with Decorator retry)
                NotificationChannelSender sender = senderFactory.getSender(req.channel());
                int attemptsUsed = sender.send(req, rendered);

                DeliveryReceipt delivered = new DeliveryReceipt(
                        req.requestId(),
                        req.idempotencyKey(),
                        req.channel(),
                        DeliveryStatus.DELIVERED,
                        attemptsUsed,
                        null);
                for (NotificationObserver observer : observers) {
                    observer.onDelivered(req, delivered);
                }
                task.future.complete(delivered);
            } catch (TemplateRenderException ex) {
                recordDeadLetter(req, task.future, "Template render error: " + ex.getMessage(), 0);
            } catch (PermanentDeliveryExceptionWithAttempts ex) {
                recordDeadLetter(req, task.future, "Permanent failure: " + ex.getMessage(), ex.attempts);
            } catch (PermanentDeliveryException ex) {
                recordDeadLetter(req, task.future, "Permanent failure: " + ex.getMessage(), 1);
            } catch (TransientDeliveryExhaustedException ex) {
                recordDeadLetter(req, task.future, "Retries exhausted: " + ex.getMessage(), ex.attempts);
            } catch (TransientDeliveryException ex) {
                recordDeadLetter(req, task.future, "Transient failure: " + ex.getMessage(), 1);
            } catch (RuntimeException ex) {
                recordDeadLetter(req, task.future, "Unexpected error: " + ex.getMessage(), 1);
            }
        }

        private void recordDeadLetter(
                NotificationRequest req,
                CompletableFuture<DeliveryReceipt> future,
                String reason,
                int attempts) {
            DeadLetterEntry entry = new DeadLetterEntry(req, reason, attempts);
            dlq.enqueue(entry);
            for (NotificationObserver observer : observers) {
                observer.onDeadLettered(entry);
            }
            future.complete(new DeliveryReceipt(
                    req.requestId(),
                    req.idempotencyKey(),
                    req.channel(),
                    DeliveryStatus.DEAD_LETTERED,
                    attempts,
                    reason));
        }

        public void shutdownAndAwait(long timeout, TimeUnit unit) throws InterruptedException {
            accepting.set(false);
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            for (Thread w : workers) {
                long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
                w.join(remainingMs);
            }
            stopped.set(true);
            for (Thread w : workers) {
                w.interrupt();
            }
        }
    }

    // =========================================================================
    // 7. Deterministic Self-Test Suite
    // =========================================================================

    private static void check(boolean condition, String msg) {
        if (!condition) {
            throw new AssertionError("CHECK FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        testMultiChannelHappyPathAndPreferences();
        testExponentialBackoffRetryAndTransientRecovery();
        testPermanentFailureAndRetryExhaustionToDlqAndReplay();
        testPriorityOrdering();
        testConcurrentIdempotencyDeduplication();
        testHighConcurrencyMixedLoad();
        System.out.println("ALL NotificationFramework TESTS PASSED!");
    }

    private static NotificationDispatcher buildTestDispatcher(
            int workers,
            UserPreferencesRepository prefs,
            TemplateEngine engine,
            ChannelTransport emailTransport,
            ChannelTransport smsTransport,
            ChannelTransport pushTransport,
            ChannelTransport slackTransport,
            List<Long> recordedBackoffDelays,
            DeadLetterQueue dlq,
            CopyOnWriteArrayList<NotificationObserver> observers) {

        ExponentialBackoffRetryPolicy policy = new ExponentialBackoffRetryPolicy(
                3,
                10L,
                100L,
                ms -> {
                    if (recordedBackoffDelays != null) {
                        synchronized (recordedBackoffDelays) {
                            recordedBackoffDelays.add(ms);
                        }
                    }
                });

        ChannelSenderFactory factory = new ChannelSenderFactory();
        factory.register(new RetryingChannelSender(new EmailSender(emailTransport), policy, observers));
        factory.register(new RetryingChannelSender(new SmsSender(smsTransport), policy, observers));
        factory.register(new RetryingChannelSender(new PushSender(pushTransport), policy, observers));
        factory.register(new RetryingChannelSender(new SlackSender(slackTransport), policy, observers));

        return new NotificationDispatcher(
                workers, prefs, engine, factory, new IdempotencyStore(), dlq, observers);
    }

    private static void testMultiChannelHappyPathAndPreferences() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        prefs.save(new UserPreferences(
                "u1",
                false,
                EnumSet.of(NotificationChannel.EMAIL, NotificationChannel.SLACK),
                Map.of(
                        NotificationChannel.EMAIL, "u1@example.com",
                        NotificationChannel.SLACK, "#alerts",
                        NotificationChannel.SMS, "+15550101"))); // SMS contact exists but channel not enabled
        prefs.save(new UserPreferences(
                "u2",
                true, // global opt-out
                EnumSet.allOf(NotificationChannel.class),
                Map.of(NotificationChannel.EMAIL, "u2@example.com")));

        TemplateEngine engine = new TemplateEngine();
        engine.register(new NotificationTemplate("otp", NotificationChannel.EMAIL, "Code {{code}}", "Your code is {{code}}"));
        engine.register(new NotificationTemplate("otp", NotificationChannel.SLACK, "Code {{code}}", "Slack OTP: {{code}}"));
        engine.register(new NotificationTemplate("otp", NotificationChannel.SMS, "", "SMS OTP: {{code}}"));

        List<RenderedNotification> sent = Collections.synchronizedList(new ArrayList<>());
        ChannelTransport okTransport = sent::add;

        DeadLetterQueue dlq = new DeadLetterQueue();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        NotificationDispatcher dispatcher = buildTestDispatcher(
                2, prefs, engine, okTransport, okTransport, okTransport, okTransport, null, dlq, observers);

        try {
            DeliveryReceipt r1 = dispatcher.submit(new NotificationRequest(
                    "k1", "u1", NotificationChannel.EMAIL, NotificationPriority.HIGH, "otp", Map.of("code", "1234")))
                    .get(5, TimeUnit.SECONDS);
            check(r1.status() == DeliveryStatus.DELIVERED, "EMAIL should be delivered");

            DeliveryReceipt r2 = dispatcher.submit(new NotificationRequest(
                    "k2", "u1", NotificationChannel.SMS, NotificationPriority.NORMAL, "otp", Map.of("code", "1234")))
                    .get(5, TimeUnit.SECONDS);
            check(r2.status() == DeliveryStatus.SKIPPED_OPT_OUT, "Disabled SMS channel should be skipped");

            DeliveryReceipt r3 = dispatcher.submit(new NotificationRequest(
                    "k3", "u2", NotificationChannel.EMAIL, NotificationPriority.CRITICAL, "otp", Map.of("code", "9999")))
                    .get(5, TimeUnit.SECONDS);
            check(r3.status() == DeliveryStatus.SKIPPED_OPT_OUT, "Global opt-out should be skipped");

            check(sent.size() == 1, "Only 1 notification should have been transmitted");
            check("Your code is 1234".equals(sent.get(0).body()), "Template body should render");
            check(dlq.size() == 0, "DLQ should be empty");
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }

    private static void testExponentialBackoffRetryAndTransientRecovery() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        prefs.save(new UserPreferences(
                "u1", false, EnumSet.of(NotificationChannel.PUSH), Map.of(NotificationChannel.PUSH, "dev-tok")));
        TemplateEngine engine = new TemplateEngine();
        engine.register(new NotificationTemplate("alert", NotificationChannel.PUSH, "Alert", "Hi {{name}}"));

        AtomicInteger attemptCounter = new AtomicInteger();
        ChannelTransport flakyTransport = n -> {
            if (attemptCounter.incrementAndGet() < 3) {
                throw new TransientDeliveryException("503 gateway timeout");
            }
        };

        List<Long> delays = new ArrayList<>();
        AtomicInteger retryObserverEvents = new AtomicInteger();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        observers.add(new NotificationObserver() {
            @Override
            public void onRetry(NotificationRequest req, int attempt, long delayMs, Throwable error) {
                retryObserverEvents.incrementAndGet();
            }
        });

        DeadLetterQueue dlq = new DeadLetterQueue();
        NotificationDispatcher dispatcher = buildTestDispatcher(
                1, prefs, engine, flakyTransport, flakyTransport, flakyTransport, flakyTransport, delays, dlq, observers);

        try {
            DeliveryReceipt receipt = dispatcher.submit(new NotificationRequest(
                    "retry-key", "u1", NotificationChannel.PUSH, NotificationPriority.HIGH, "alert", Map.of("name", "Bob")))
                    .get(5, TimeUnit.SECONDS);
            check(receipt.status() == DeliveryStatus.DELIVERED, "Should succeed on 3rd attempt");
            check(receipt.attempts() == 3, "Expected 3 attempts, got " + receipt.attempts());
            check(retryObserverEvents.get() == 2, "Expected 2 retry observer callbacks");
            check(delays.equals(List.of(10L, 20L)), "Expected exponential backoff [10, 20], got " + delays);
            check(dlq.size() == 0, "DLQ should be empty");
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }

    private static void testPermanentFailureAndRetryExhaustionToDlqAndReplay() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        prefs.save(new UserPreferences(
                "u1", false,
                EnumSet.of(NotificationChannel.EMAIL, NotificationChannel.SMS),
                Map.of(NotificationChannel.EMAIL, "bad-addr", NotificationChannel.SMS, "+1555")));

        TemplateEngine engine = new TemplateEngine();
        engine.register(new NotificationTemplate("msg", NotificationChannel.EMAIL, "Sub", "Hello"));
        engine.register(new NotificationTemplate("msg", NotificationChannel.SMS, "Sub", "Hello"));

        AtomicBoolean failSms = new AtomicBoolean(true);
        ChannelTransport emailPermanentFail = n -> {
            throw new PermanentDeliveryException("Invalid recipient address");
        };
        ChannelTransport smsFlaky = n -> {
            if (failSms.get()) {
                throw new TransientDeliveryException("Provider down");
            }
        };

        DeadLetterQueue dlq = new DeadLetterQueue();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        NotificationDispatcher dispatcher = buildTestDispatcher(
                1, prefs, engine, emailPermanentFail, smsFlaky, smsFlaky, smsFlaky, null, dlq, observers);

        try {
            DeliveryReceipt emailRes = dispatcher.submit(new NotificationRequest(
                    "perm-1", "u1", NotificationChannel.EMAIL, NotificationPriority.NORMAL, "msg", Map.of()))
                    .get(5, TimeUnit.SECONDS);
            check(emailRes.status() == DeliveryStatus.DEAD_LETTERED, "Permanent error must go to DLQ");
            check(emailRes.attempts() == 1, "Permanent error must NOT retry, attempts=" + emailRes.attempts());

            DeliveryReceipt smsRes = dispatcher.submit(new NotificationRequest(
                    "exh-1", "u1", NotificationChannel.SMS, NotificationPriority.NORMAL, "msg", Map.of()))
                    .get(5, TimeUnit.SECONDS);
            check(smsRes.status() == DeliveryStatus.DEAD_LETTERED, "Exhausted retries must go to DLQ");
            check(smsRes.attempts() == 3, "Expected 3 attempts before DLQ, got " + smsRes.attempts());
            check(dlq.size() == 2, "DLQ should have 2 entries");

            // Now recover SMS and replay DLQ
            failSms.set(false);
            List<CompletableFuture<DeliveryReceipt>> replayed = dlq.reprocessAll(dispatcher);
            check(replayed.size() == 2, "Replayed 2 DLQ items");
            int deliveredCount = 0;
            for (CompletableFuture<DeliveryReceipt> f : replayed) {
                if (f.get(5, TimeUnit.SECONDS).status() == DeliveryStatus.DELIVERED) {
                    deliveredCount++;
                }
            }
            check(deliveredCount == 1, "Recovered SMS should deliver on replay while permanent email fails again");
            check(dlq.size() == 1, "Only permanent email failure should remain in DLQ");
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }

    private static void testPriorityOrdering() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        prefs.save(new UserPreferences(
                "u1", false, EnumSet.of(NotificationChannel.SLACK), Map.of(NotificationChannel.SLACK, "#ops")));
        TemplateEngine engine = new TemplateEngine();
        engine.register(new NotificationTemplate("p", NotificationChannel.SLACK, "S", "{{tag}}"));

        CountDownLatch gate = new CountDownLatch(1);
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        ChannelTransport gatedTransport = n -> {
            try {
                gate.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            order.add(n.body());
        };

        DeadLetterQueue dlq = new DeadLetterQueue();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        // 1 worker so queue holds subsequent tasks while first task blocks on gate
        NotificationDispatcher dispatcher = buildTestDispatcher(
                1, prefs, engine, gatedTransport, gatedTransport, gatedTransport, gatedTransport, null, dlq, observers);

        try {
            // Task 0 immediately picked up by worker and blocks on gate
            CompletableFuture<DeliveryReceipt> f0 = dispatcher.submit(new NotificationRequest(
                    "p0", "u1", NotificationChannel.SLACK, NotificationPriority.LOW, "p", Map.of("tag", "GATE")));
            // Give worker a moment to dequeue Task 0
            Thread.sleep(30);

            CompletableFuture<DeliveryReceipt> fLow = dispatcher.submit(new NotificationRequest(
                    "p1", "u1", NotificationChannel.SLACK, NotificationPriority.LOW, "p", Map.of("tag", "LOW")));
            CompletableFuture<DeliveryReceipt> fNorm = dispatcher.submit(new NotificationRequest(
                    "p2", "u1", NotificationChannel.SLACK, NotificationPriority.NORMAL, "p", Map.of("tag", "NORMAL")));
            CompletableFuture<DeliveryReceipt> fCrit = dispatcher.submit(new NotificationRequest(
                    "p3", "u1", NotificationChannel.SLACK, NotificationPriority.CRITICAL, "p", Map.of("tag", "CRITICAL")));
            CompletableFuture<DeliveryReceipt> fHigh = dispatcher.submit(new NotificationRequest(
                    "p4", "u1", NotificationChannel.SLACK, NotificationPriority.HIGH, "p", Map.of("tag", "HIGH")));

            gate.countDown();
            CompletableFuture.allOf(f0, fLow, fNorm, fCrit, fHigh).get(5, TimeUnit.SECONDS);

            check(order.equals(List.of("GATE", "CRITICAL", "HIGH", "NORMAL", "LOW")),
                    "Expected priority order [GATE, CRITICAL, HIGH, NORMAL, LOW], got " + order);
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }

    private static void testConcurrentIdempotencyDeduplication() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        prefs.save(new UserPreferences(
                "u1", false, EnumSet.of(NotificationChannel.EMAIL), Map.of(NotificationChannel.EMAIL, "u1@test.com")));
        TemplateEngine engine = new TemplateEngine();
        engine.register(new NotificationTemplate("dup", NotificationChannel.EMAIL, "S", "Body"));

        AtomicInteger sentCount = new AtomicInteger();
        ChannelTransport transport = n -> sentCount.incrementAndGet();

        DeadLetterQueue dlq = new DeadLetterQueue();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        NotificationDispatcher dispatcher = buildTestDispatcher(
                4, prefs, engine, transport, transport, transport, transport, null, dlq, observers);

        int threads = 20;
        ExecutorService callers = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<DeliveryReceipt>> futures = Collections.synchronizedList(new ArrayList<>());

        try {
            for (int i = 0; i < threads; i++) {
                callers.submit(() -> {
                    try {
                        start.await();
                        futures.add(dispatcher.submit(new NotificationRequest(
                                "same-idem-key",
                                "u1",
                                NotificationChannel.EMAIL,
                                NotificationPriority.HIGH,
                                "dup",
                                Map.of())));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            start.countDown();
            callers.shutdown();
            check(callers.awaitTermination(5, TimeUnit.SECONDS), "Caller pool timeout");

            int delivered = 0;
            int deduped = 0;
            for (CompletableFuture<DeliveryReceipt> f : futures) {
                DeliveryStatus st = f.get(5, TimeUnit.SECONDS).status();
                if (st == DeliveryStatus.DELIVERED) delivered++;
                else if (st == DeliveryStatus.DEDUPLICATED) deduped++;
            }
            check(delivered == 1, "Exactly 1 request should deliver, got " + delivered);
            check(deduped == threads - 1, "Expected " + (threads - 1) + " deduplicated, got " + deduped);
            check(sentCount.get() == 1, "Transport must be invoked exactly once, got " + sentCount.get());
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }

    private static void testHighConcurrencyMixedLoad() throws Exception {
        UserPreferencesRepository prefs = new UserPreferencesRepository();
        for (int u = 0; u < 10; u++) {
            prefs.save(new UserPreferences(
                    "user-" + u,
                    false,
                    EnumSet.allOf(NotificationChannel.class),
                    Map.of(
                            NotificationChannel.EMAIL, "u" + u + "@x.com",
                            NotificationChannel.SMS, "+100" + u,
                            NotificationChannel.PUSH, "tok-" + u,
                            NotificationChannel.SLACK, "@u" + u)));
        }

        TemplateEngine engine = new TemplateEngine();
        for (NotificationChannel ch : NotificationChannel.values()) {
            engine.register(new NotificationTemplate("welcome", ch, "Hi {{u}}", "Welcome {{u}}"));
        }

        AtomicInteger totalDelivered = new AtomicInteger();
        ChannelTransport transport = n -> totalDelivered.incrementAndGet();

        DeadLetterQueue dlq = new DeadLetterQueue();
        CopyOnWriteArrayList<NotificationObserver> observers = new CopyOnWriteArrayList<>();
        NotificationDispatcher dispatcher = buildTestDispatcher(
                8, prefs, engine, transport, transport, transport, transport, null, dlq, observers);

        int producers = 10;
        int perProducer = 50;
        ExecutorService pool = Executors.newFixedThreadPool(producers);
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<DeliveryReceipt>> all = Collections.synchronizedList(new ArrayList<>());

        try {
            NotificationChannel[] channels = NotificationChannel.values();
            NotificationPriority[] priorities = NotificationPriority.values();
            for (int p = 0; p < producers; p++) {
                final int pid = p;
                pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < perProducer; i++) {
                            String uid = "user-" + ((pid + i) % 10);
                            NotificationChannel ch = channels[(pid + i) % channels.length];
                            NotificationPriority pr = priorities[i % priorities.length];
                            all.add(dispatcher.submit(new NotificationRequest(
                                    "load-" + pid + "-" + i,
                                    uid,
                                    ch,
                                    pr,
                                    "welcome",
                                    Map.of("u", uid))));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }
            start.countDown();
            pool.shutdown();
            check(pool.awaitTermination(10, TimeUnit.SECONDS), "Producers timed out");

            for (CompletableFuture<DeliveryReceipt> f : all) {
                check(f.get(5, TimeUnit.SECONDS).status() == DeliveryStatus.DELIVERED, "All should deliver");
            }
            check(totalDelivered.get() == producers * perProducer, "Total delivered mismatch");
        } finally {
            dispatcher.shutdownAndAwait(5, TimeUnit.SECONDS);
        }
    }
}
