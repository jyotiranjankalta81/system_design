import java.io.BufferedWriter;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Low-Level Design #81: Thread-Safe Extensible Logging Framework.
 *
 * <p>Key Patterns & Components:
 * <ul>
 *   <li>LogLevel enum with severity ordering (TRACE..FATAL).</li>
 *   <li>Chain of Responsibility (LoggerHandler chain by LogLevel) + LogFilter predicates.</li>
 *   <li>Strategy (LogFormatter: PlainTextFormatter, JsonFormatter; OverflowPolicy).</li>
 *   <li>Observer / Sink (LogAppender: ConsoleAppender, InMemoryAppender, FileAppender).</li>
 *   <li>Decorator / Active Object (AsyncAppender) with custom bounded queue (ReentrantLock + Conditions),
 *       configurable backpressure/overflow fallback, graceful flush(), and shutdown().</li>
 *   <li>Registry / Factory (LoggerManager) with hierarchical logger name lookup and ThreadLocal MDC.</li>
 * </ul>
 */
public class LoggingFramework {

    // =========================================================================
    // 1. Domain Enums, Exceptions & Immutable LogRecord
    // =========================================================================

    public enum LogLevel {
        TRACE(10),
        DEBUG(20),
        INFO(30),
        WARN(40),
        ERROR(50),
        FATAL(60),
        OFF(Integer.MAX_VALUE);

        private final int severity;

        LogLevel(int severity) {
            this.severity = severity;
        }

        public int severity() {
            return severity;
        }

        public boolean isEnabledFor(LogLevel threshold) {
            return this.severity >= threshold.severity && threshold != OFF;
        }
    }

    public enum OverflowPolicy {
        /** Drop incoming record immediately when queue is full. */
        DROP_NEWEST,
        /** Evict oldest queued record to make room for incoming record. */
        DROP_OLDEST,
        /** Execute append synchronously on the caller thread when queue is full. */
        CALLER_RUNS,
        /** Block caller up to configured timeout; fall back to caller thread if still full. */
        BLOCK_WITH_TIMEOUT_THEN_CALLER_RUNS
    }

    public static class LoggingException extends RuntimeException {
        public LoggingException(String message, Throwable cause) {
            super(message, cause);
        }

        public LoggingException(String message) {
            super(message);
        }
    }

    public static final class LogRecord {
        private final Instant timestamp;
        private final LogLevel level;
        private final String loggerName;
        private final String threadName;
        private final String message;
        private final Throwable throwable;
        private final Map<String, String> mdc;

        public LogRecord(
                Instant timestamp,
                LogLevel level,
                String loggerName,
                String threadName,
                String message,
                Throwable throwable,
                Map<String, String> mdc) {
            this.timestamp = Objects.requireNonNull(timestamp, "timestamp");
            this.level = Objects.requireNonNull(level, "level");
            this.loggerName = Objects.requireNonNull(loggerName, "loggerName");
            this.threadName = Objects.requireNonNull(threadName, "threadName");
            this.message = Objects.requireNonNull(message, "message");
            this.throwable = throwable;
            this.mdc = (mdc == null || mdc.isEmpty())
                    ? Collections.emptyMap()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(mdc));
        }

        public Instant timestamp() {
            return timestamp;
        }

        public LogLevel level() {
            return level;
        }

        public String loggerName() {
            return loggerName;
        }

        public String threadName() {
            return threadName;
        }

        public String message() {
            return message;
        }

        public Throwable throwable() {
            return throwable;
        }

        public Map<String, String> mdc() {
            return mdc;
        }
    }

    // =========================================================================
    // 2. Thread-Local Mapped Diagnostic Context (MDC)
    // =========================================================================

    public static final class LogContext {
        private static final ThreadLocal<Map<String, String>> CONTEXT =
                ThreadLocal.withInitial(LinkedHashMap::new);

        private LogContext() {}

        public static void put(String key, String value) {
            Objects.requireNonNull(key, "MDC key");
            if (value == null) {
                CONTEXT.get().remove(key);
            } else {
                CONTEXT.get().put(key, value);
            }
        }

        public static String get(String key) {
            return CONTEXT.get().get(key);
        }

        public static void remove(String key) {
            CONTEXT.get().remove(key);
        }

        public static Map<String, String> snapshot() {
            Map<String, String> map = CONTEXT.get();
            return map.isEmpty() ? Collections.emptyMap() : new LinkedHashMap<>(map);
        }

        public static void clear() {
            CONTEXT.remove();
        }
    }

    // =========================================================================
    // 3. Strategy Pattern: LogFormatter & LogFilter
    // =========================================================================

    public interface LogFormatter {
        String format(LogRecord record);
    }

    public static final class PlainTextFormatter implements LogFormatter {
        private static final DateTimeFormatter ISO_FORMATTER =
                DateTimeFormatter.ISO_OFFSET_DATE_TIME.withZone(ZoneOffset.UTC);

        @Override
        public String format(LogRecord record) {
            StringBuilder sb = new StringBuilder(128);
            sb.append(ISO_FORMATTER.format(record.timestamp()))
              .append(" [").append(record.threadName()).append(']')
              .append(' ').append(record.level().name())
              .append(' ').append(record.loggerName())
              .append(" - ").append(record.message());
            if (!record.mdc().isEmpty()) {
                sb.append(" mdc=").append(record.mdc());
            }
            if (record.throwable() != null) {
                sb.append(" | ex=").append(record.throwable().getClass().getSimpleName())
                  .append(':').append(record.throwable().getMessage());
            }
            return sb.toString();
        }
    }

    public static final class JsonFormatter implements LogFormatter {
        private static final DateTimeFormatter ISO_FORMATTER =
                DateTimeFormatter.ISO_OFFSET_DATE_TIME.withZone(ZoneOffset.UTC);

        @Override
        public String format(LogRecord record) {
            StringBuilder sb = new StringBuilder(192);
            sb.append('{');
            appendJsonField(sb, "timestamp", ISO_FORMATTER.format(record.timestamp()), true);
            appendJsonField(sb, "level", record.level().name(), false);
            appendJsonField(sb, "logger", record.loggerName(), false);
            appendJsonField(sb, "thread", record.threadName(), false);
            appendJsonField(sb, "message", record.message(), false);
            if (!record.mdc().isEmpty()) {
                sb.append(",\"mdc\":{");
                boolean first = true;
                for (Map.Entry<String, String> entry : record.mdc().entrySet()) {
                    appendJsonField(sb, entry.getKey(), entry.getValue(), first);
                    first = false;
                }
                sb.append('}');
            }
            if (record.throwable() != null) {
                appendJsonField(
                        sb,
                        "exception",
                        record.throwable().getClass().getName() + ": " + record.throwable().getMessage(),
                        false);
            }
            sb.append('}');
            return sb.toString();
        }

        private static void appendJsonField(StringBuilder sb, String key, String value, boolean first) {
            if (!first) {
                sb.append(',');
            }
            sb.append('"').append(escapeJson(key)).append("\":");
            if (value == null) {
                sb.append("null");
            } else {
                sb.append('"').append(escapeJson(value)).append('"');
            }
        }

        private static String escapeJson(String input) {
            StringBuilder out = new StringBuilder(input.length() + 8);
            for (int i = 0; i < input.length(); i++) {
                char c = input.charAt(i);
                switch (c) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '\b' -> out.append("\\b");
                    case '\f' -> out.append("\\f");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            out.append(String.format("\\u%04x", (int) c));
                        } else {
                            out.append(c);
                        }
                    }
                }
            }
            return out.toString();
        }
    }

    @FunctionalInterface
    public interface LogFilter {
        boolean shouldLog(LogRecord record);
    }

    // =========================================================================
    // 4. Observer / Sink Pattern: LogAppender Implementations
    // =========================================================================

    public interface LogAppender {
        String name();

        void append(LogRecord record);

        default void flush() {}

        default void close() {}
    }

    public static abstract class AbstractFormattedAppender implements LogAppender {
        private final String name;
        private volatile LogFormatter formatter;
        private volatile LogLevel threshold;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        protected AbstractFormattedAppender(String name, LogFormatter formatter, LogLevel threshold) {
            this.name = Objects.requireNonNull(name, "appender name");
            this.formatter = Objects.requireNonNull(formatter, "formatter");
            this.threshold = Objects.requireNonNull(threshold, "threshold");
        }

        @Override
        public String name() {
            return name;
        }

        public void setFormatter(LogFormatter formatter) {
            this.formatter = Objects.requireNonNull(formatter, "formatter");
        }

        public LogFormatter getFormatter() {
            return formatter;
        }

        public void setThreshold(LogLevel threshold) {
            this.threshold = Objects.requireNonNull(threshold, "threshold");
        }

        public LogLevel getThreshold() {
            return threshold;
        }

        public boolean isClosed() {
            return closed.get();
        }

        @Override
        public final void append(LogRecord record) {
            if (closed.get() || record == null || !record.level().isEnabledFor(threshold)) {
                return;
            }
            String formatted = formatter.format(record);
            writeFormatted(record, formatted);
        }

        protected abstract void writeFormatted(LogRecord record, String formattedLine);

        protected boolean markClosed() {
            return closed.compareAndSet(false, true);
        }
    }

    public static final class ConsoleAppender extends AbstractFormattedAppender {
        private final PrintStream stream;
        private final ReentrantLock writeLock = new ReentrantLock();

        public ConsoleAppender(String name, LogFormatter formatter, LogLevel threshold, PrintStream stream) {
            super(name, formatter, threshold);
            this.stream = Objects.requireNonNull(stream, "stream");
        }

        @Override
        protected void writeFormatted(LogRecord record, String formattedLine) {
            writeLock.lock();
            try {
                if (!isClosed()) {
                    stream.println(formattedLine);
                }
            } finally {
                writeLock.unlock();
            }
        }

        @Override
        public void flush() {
            writeLock.lock();
            try {
                stream.flush();
            } finally {
                writeLock.unlock();
            }
        }

        @Override
        public void close() {
            if (markClosed()) {
                flush();
            }
        }
    }

    public static final class InMemoryAppender extends AbstractFormattedAppender {
        private final int maxEntries;
        private final Deque<String> formattedLines = new ArrayDeque<>();
        private final Deque<LogRecord> records = new ArrayDeque<>();
        private final ReentrantLock lock = new ReentrantLock();

        public InMemoryAppender(String name, LogFormatter formatter, LogLevel threshold, int maxEntries) {
            super(name, formatter, threshold);
            if (maxEntries <= 0) {
                throw new IllegalArgumentException("maxEntries must be > 0");
            }
            this.maxEntries = maxEntries;
        }

        @Override
        protected void writeFormatted(LogRecord record, String formattedLine) {
            lock.lock();
            try {
                if (isClosed()) {
                    return;
                }
                if (formattedLines.size() >= maxEntries) {
                    formattedLines.pollFirst();
                    records.pollFirst();
                }
                formattedLines.addLast(formattedLine);
                records.addLast(record);
            } finally {
                lock.unlock();
            }
        }

        public List<String> snapshotLines() {
            lock.lock();
            try {
                return new ArrayList<>(formattedLines);
            } finally {
                lock.unlock();
            }
        }

        public List<LogRecord> snapshotRecords() {
            lock.lock();
            try {
                return new ArrayList<>(records);
            } finally {
                lock.unlock();
            }
        }

        public int size() {
            lock.lock();
            try {
                return formattedLines.size();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            markClosed();
        }
    }

    public static final class FileAppender extends AbstractFormattedAppender {
        private final Path filePath;
        private final BufferedWriter writer;
        private final ReentrantLock ioLock = new ReentrantLock();

        public FileAppender(String name, LogFormatter formatter, LogLevel threshold, Path filePath) {
            super(name, formatter, threshold);
            this.filePath = Objects.requireNonNull(filePath, "filePath");
            try {
                Path parent = filePath.getParent();
                if (parent != null) {
                    Files.createDirectories(parent);
                }
                this.writer = Files.newBufferedWriter(
                        filePath,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new LoggingException("Failed to open log file: " + filePath, e);
            }
        }

        public Path getFilePath() {
            return filePath;
        }

        @Override
        protected void writeFormatted(LogRecord record, String formattedLine) {
            ioLock.lock();
            try {
                if (isClosed()) {
                    return;
                }
                writer.write(formattedLine);
                writer.newLine();
            } catch (IOException e) {
                throw new LoggingException("Failed writing to log file: " + filePath, e);
            } finally {
                ioLock.unlock();
            }
        }

        @Override
        public void flush() {
            ioLock.lock();
            try {
                if (!isClosed()) {
                    writer.flush();
                }
            } catch (IOException e) {
                throw new LoggingException("Failed flushing log file: " + filePath, e);
            } finally {
                ioLock.unlock();
            }
        }

        @Override
        public void close() {
            if (!markClosed()) {
                return;
            }
            ioLock.lock();
            try {
                writer.flush();
                writer.close();
            } catch (IOException e) {
                throw new LoggingException("Failed closing log file: " + filePath, e);
            } finally {
                ioLock.unlock();
            }
        }
    }

    // =========================================================================
    // 5. Decorator / Active Object: Thread-Safe Bounded AsyncAppender
    // =========================================================================

    /**
     * Wraps one or more downstream {@link LogAppender} instances behind a bounded queue
     * protected by a {@link ReentrantLock} and {@link Condition}s. Supports graceful
     * flush barriers and shutdown draining.
     */
    public static final class AsyncAppender implements LogAppender {
        private static final class QueueItem {
            final LogRecord record;
            final CountDownLatch flushLatch; // non-null only for flush barrier items

            QueueItem(LogRecord record, CountDownLatch flushLatch) {
                this.record = record;
                this.flushLatch = flushLatch;
            }

            boolean isBarrier() {
                return flushLatch != null;
            }
        }

        private final String name;
        private final List<LogAppender> delegates;
        private final OverflowPolicy overflowPolicy;
        private final long blockTimeoutMs;
        private final int capacity;

        private final Deque<QueueItem> queue = new ArrayDeque<>();
        private final ReentrantLock queueLock = new ReentrantLock();
        private final Condition notEmpty = queueLock.newCondition();
        private final Condition notFull = queueLock.newCondition();

        private final AtomicBoolean closed = new AtomicBoolean(false);
        private final AtomicLong enqueuedCount = new AtomicLong();
        private final AtomicLong processedCount = new AtomicLong();
        private final AtomicLong droppedCount = new AtomicLong();
        private final AtomicLong callerRunsCount = new AtomicLong();

        private final Thread workerThread;

        public AsyncAppender(
                String name,
                List<LogAppender> delegates,
                int capacity,
                OverflowPolicy overflowPolicy,
                long blockTimeoutMs) {
            this.name = Objects.requireNonNull(name, "name");
            if (delegates == null || delegates.isEmpty()) {
                throw new IllegalArgumentException("At least one delegate appender is required");
            }
            if (capacity <= 0) {
                throw new IllegalArgumentException("capacity must be > 0");
            }
            this.delegates = List.copyOf(delegates);
            this.capacity = capacity;
            this.overflowPolicy = Objects.requireNonNull(overflowPolicy, "overflowPolicy");
            this.blockTimeoutMs = Math.max(0L, blockTimeoutMs);

            this.workerThread = new Thread(this::drainLoop, "async-appender-" + name);
            this.workerThread.setDaemon(true);
            this.workerThread.start();
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public void append(LogRecord record) {
            if (record == null || closed.get()) {
                return;
            }

            boolean runOnCaller = false;
            queueLock.lock();
            try {
                if (closed.get()) {
                    return;
                }
                if (queue.size() < capacity) {
                    queue.addLast(new QueueItem(record, null));
                    enqueuedCount.incrementAndGet();
                    notEmpty.signal();
                    return;
                }

                // Queue is full: apply configured OverflowPolicy
                switch (overflowPolicy) {
                    case DROP_NEWEST -> droppedCount.incrementAndGet();
                    case DROP_OLDEST -> {
                        // Never discard a flush barrier; drop oldest log record if present.
                        QueueItem oldest = queue.peekFirst();
                        if (oldest != null && !oldest.isBarrier()) {
                            queue.pollFirst();
                            droppedCount.incrementAndGet();
                            queue.addLast(new QueueItem(record, null));
                            enqueuedCount.incrementAndGet();
                            notEmpty.signal();
                        } else {
                            droppedCount.incrementAndGet();
                        }
                    }
                    case CALLER_RUNS -> runOnCaller = true;
                    case BLOCK_WITH_TIMEOUT_THEN_CALLER_RUNS -> {
                        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(blockTimeoutMs);
                        while (queue.size() >= capacity && !closed.get() && remainingNanos > 0) {
                            try {
                                remainingNanos = notFull.awaitNanos(remainingNanos);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                runOnCaller = true;
                                break;
                            }
                        }
                        if (!closed.get() && queue.size() < capacity && !runOnCaller) {
                            queue.addLast(new QueueItem(record, null));
                            enqueuedCount.incrementAndGet();
                            notEmpty.signal();
                            return;
                        }
                        if (!closed.get()) {
                            runOnCaller = true;
                        }
                    }
                }
            } finally {
                queueLock.unlock();
            }

            if (runOnCaller) {
                callerRunsCount.incrementAndGet();
                dispatchToDelegates(record);
                processedCount.incrementAndGet();
            }
        }

        @Override
        public void flush() {
            if (closed.get()) {
                return;
            }
            CountDownLatch barrier = new CountDownLatch(1);
            queueLock.lock();
            try {
                if (closed.get()) {
                    return;
                }
                // Wait briefly if queue is full so barrier always enters the pipeline
                while (queue.size() >= capacity && !closed.get()) {
                    try {
                        notFull.await(10, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (!closed.get()) {
                    queue.addLast(new QueueItem(null, barrier));
                    notEmpty.signal();
                } else {
                    return;
                }
            } finally {
                queueLock.unlock();
            }

            try {
                barrier.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            for (LogAppender delegate : delegates) {
                delegate.flush();
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            queueLock.lock();
            try {
                notEmpty.signalAll();
                notFull.signalAll();
            } finally {
                queueLock.unlock();
            }
            try {
                workerThread.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            for (LogAppender delegate : delegates) {
                delegate.flush();
                delegate.close();
            }
        }

        private void drainLoop() {
            while (true) {
                QueueItem item;
                queueLock.lock();
                try {
                    while (queue.isEmpty() && !closed.get()) {
                        try {
                            notEmpty.await();
                        } catch (InterruptedException e) {
                            if (closed.get()) {
                                break;
                            }
                        }
                    }
                    if (queue.isEmpty() && closed.get()) {
                        break;
                    }
                    item = queue.pollFirst();
                    notFull.signal();
                } finally {
                    queueLock.unlock();
                }

                if (item == null) {
                    continue;
                }
                if (item.isBarrier()) {
                    for (LogAppender delegate : delegates) {
                        delegate.flush();
                    }
                    item.flushLatch.countDown();
                } else {
                    dispatchToDelegates(item.record);
                    processedCount.incrementAndGet();
                }
            }
        }

        private void dispatchToDelegates(LogRecord record) {
            for (LogAppender delegate : delegates) {
                try {
                    delegate.append(record);
                } catch (RuntimeException ignored) {
                    // Appender isolation: one failing sink must not prevent delivery to others.
                }
            }
        }

        public long getEnqueuedCount() {
            return enqueuedCount.get();
        }

        public long getProcessedCount() {
            return processedCount.get();
        }

        public long getDroppedCount() {
            return droppedCount.get();
        }

        public long getCallerRunsCount() {
            return callerRunsCount.get();
        }
    }

    // =========================================================================
    // 6. Chain of Responsibility: LoggerHandler Chain by LogLevel
    // =========================================================================

    public static abstract class LoggerHandler {
        private final LogLevel handledLevel;
        private LoggerHandler next;

        protected LoggerHandler(LogLevel handledLevel) {
            this.handledLevel = Objects.requireNonNull(handledLevel, "handledLevel");
        }

        public LoggerHandler setNext(LoggerHandler next) {
            this.next = next;
            return next;
        }

        public final void handle(
                LogRecord record,
                LogLevel effectiveMinLevel,
                List<LogFilter> filters,
                List<LogAppender> appenders) {
            if (!record.level().isEnabledFor(effectiveMinLevel)) {
                return;
            }
            if (record.level() == handledLevel) {
                for (LogFilter filter : filters) {
                    if (!filter.shouldLog(record)) {
                        return;
                    }
                }
                for (LogAppender appender : appenders) {
                    appender.append(record);
                }
                return;
            }
            if (next != null) {
                next.handle(record, effectiveMinLevel, filters, appenders);
            }
        }
    }

    public static final class TraceHandler extends LoggerHandler {
        public TraceHandler() {
            super(LogLevel.TRACE);
        }
    }

    public static final class DebugHandler extends LoggerHandler {
        public DebugHandler() {
            super(LogLevel.DEBUG);
        }
    }

    public static final class InfoHandler extends LoggerHandler {
        public InfoHandler() {
            super(LogLevel.INFO);
        }
    }

    public static final class WarnHandler extends LoggerHandler {
        public WarnHandler() {
            super(LogLevel.WARN);
        }
    }

    public static final class ErrorHandler extends LoggerHandler {
        public ErrorHandler() {
            super(LogLevel.ERROR);
        }
    }

    public static final class FatalHandler extends LoggerHandler {
        public FatalHandler() {
            super(LogLevel.FATAL);
        }
    }

    // =========================================================================
    // 7. Logger & Hierarchical LoggerManager Registry
    // =========================================================================

    public static final class Logger {
        private final String name;
        private final Logger parent;
        private final LoggerHandler handlerChain;
        private volatile LogLevel level; // nullable -> inherits from parent
        private volatile boolean additive = true;
        private final CopyOnWriteArrayList<LogAppender> appenders = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<LogFilter> filters = new CopyOnWriteArrayList<>();

        Logger(String name, Logger parent, LogLevel initialLevel, LoggerHandler handlerChain) {
            this.name = Objects.requireNonNull(name, "name");
            this.parent = parent;
            this.level = initialLevel;
            this.handlerChain = Objects.requireNonNull(handlerChain, "handlerChain");
        }

        public String getName() {
            return name;
        }

        public void setLevel(LogLevel level) {
            if (parent == null && level == null) {
                throw new IllegalArgumentException("Root logger level cannot be null");
            }
            this.level = level;
        }

        public LogLevel getEffectiveLevel() {
            Logger cur = this;
            while (cur != null) {
                LogLevel lvl = cur.level;
                if (lvl != null) {
                    return lvl;
                }
                cur = cur.parent;
            }
            return LogLevel.INFO;
        }

        public void setAdditive(boolean additive) {
            this.additive = additive;
        }

        public void addAppender(LogAppender appender) {
            appenders.addIfAbsent(Objects.requireNonNull(appender, "appender"));
        }

        public void removeAppender(LogAppender appender) {
            appenders.remove(appender);
        }

        public void addFilter(LogFilter filter) {
            filters.addIfAbsent(Objects.requireNonNull(filter, "filter"));
        }

        public void trace(String msg) { log(LogLevel.TRACE, msg, null); }
        public void debug(String msg) { log(LogLevel.DEBUG, msg, null); }
        public void info(String msg)  { log(LogLevel.INFO, msg, null); }
        public void warn(String msg)  { log(LogLevel.WARN, msg, null); }
        public void error(String msg) { log(LogLevel.ERROR, msg, null); }
        public void error(String msg, Throwable t) { log(LogLevel.ERROR, msg, t); }
        public void fatal(String msg, Throwable t) { log(LogLevel.FATAL, msg, t); }

        public void log(LogLevel msgLevel, String message, Throwable throwable) {
            LogLevel effectiveLevel = getEffectiveLevel();
            if (!msgLevel.isEnabledFor(effectiveLevel)) {
                return;
            }
            LogRecord record = new LogRecord(
                    Instant.now(),
                    msgLevel,
                    name,
                    Thread.currentThread().getName(),
                    message,
                    throwable,
                    LogContext.snapshot());

            dispatchAlongHierarchy(record, effectiveLevel);
        }

        private void dispatchAlongHierarchy(LogRecord record, LogLevel effectiveLevel) {
            Logger current = this;
            while (current != null) {
                if (!current.appenders.isEmpty() || !current.filters.isEmpty()) {
                    current.handlerChain.handle(record, effectiveLevel, current.filters, current.appenders);
                }
                if (!current.additive) {
                    break;
                }
                current = current.parent;
            }
        }
    }

    public static final class LoggerManager {
        private static final String ROOT_NAME = "ROOT";
        private final ConcurrentHashMap<String, Logger> loggers = new ConcurrentHashMap<>();
        private final LoggerHandler defaultChain;
        private final Logger rootLogger;

        public LoggerManager() {
            this.defaultChain = buildDefaultChain();
            this.rootLogger = new Logger(ROOT_NAME, null, LogLevel.INFO, defaultChain);
            this.loggers.put(ROOT_NAME, rootLogger);
        }

        private static LoggerHandler buildDefaultChain() {
            TraceHandler trace = new TraceHandler();
            DebugHandler debug = new DebugHandler();
            InfoHandler info = new InfoHandler();
            WarnHandler warn = new WarnHandler();
            ErrorHandler error = new ErrorHandler();
            FatalHandler fatal = new FatalHandler();
            trace.setNext(debug).setNext(info).setNext(warn).setNext(error).setNext(fatal);
            return trace;
        }

        public Logger getRootLogger() {
            return rootLogger;
        }

        public Logger getLogger(String name) {
            if (name == null || name.isBlank() || ROOT_NAME.equals(name)) {
                return rootLogger;
            }
            Logger existing = loggers.get(name);
            if (existing != null) {
                return existing;
            }
            // Resolve ancestors iteratively from top-down to avoid ConcurrentHashMap recursive computeIfAbsent.
            Logger parent = rootLogger;
            int searchFrom = 0;
            while (true) {
                int dot = name.indexOf('.', searchFrom);
                String prefix = (dot < 0) ? name : name.substring(0, dot);
                final Logger currentParent = parent;
                parent = loggers.computeIfAbsent(
                        prefix,
                        k -> new Logger(k, currentParent, null, defaultChain));
                if (dot < 0) {
                    return parent;
                }
                searchFrom = dot + 1;
            }
        }

        public void shutdown() {
            for (Logger logger : loggers.values()) {
                for (LogAppender appender : logger.appenders) {
                    appender.flush();
                    appender.close();
                }
            }
        }
    }

    // =========================================================================
    // 8. Deterministic Self-Test Suite
    // =========================================================================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("CHECK FAILED: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        testLevelFilteringAndChainOfResponsibility();
        testFormattersAndMdc();
        testHierarchicalInheritanceAndAdditivity();
        testFileAppenderAndAsyncFlushShutdown();
        testAsyncOverflowPolicies();
        testHighConcurrencyLogging();
        System.out.println("ALL LoggingFramework TESTS PASSED!");
    }

    private static void testLevelFilteringAndChainOfResponsibility() {
        LoggerManager manager = new LoggerManager();
        InMemoryAppender mem = new InMemoryAppender("mem", new PlainTextFormatter(), LogLevel.TRACE, 100);
        Logger root = manager.getRootLogger();
        root.addAppender(mem);
        root.setLevel(LogLevel.WARN);

        Logger svc = manager.getLogger("com.acme.payment");
        svc.trace("t");
        svc.debug("d");
        svc.info("i");
        svc.warn("w");
        svc.error("e");
        svc.fatal("f", new IllegalStateException("boom"));

        List<LogRecord> records = mem.snapshotRecords();
        check(records.size() == 3, "Expected 3 records at WARN+, got " + records.size());
        check(records.get(0).level() == LogLevel.WARN, "First should be WARN");
        check(records.get(1).level() == LogLevel.ERROR, "Second should be ERROR");
        check(records.get(2).level() == LogLevel.FATAL, "Third should be FATAL");
    }

    private static void testFormattersAndMdc() {
        LoggerManager manager = new LoggerManager();
        JsonFormatter jsonFormatter = new JsonFormatter();
        InMemoryAppender mem = new InMemoryAppender("json-mem", jsonFormatter, LogLevel.INFO, 50);
        Logger logger = manager.getLogger("com.acme.auth");
        logger.setLevel(LogLevel.INFO);
        logger.addAppender(mem);
        logger.setAdditive(false);

        LogContext.put("traceId", "req-99");
        LogContext.put("user", "alice\"dev");
        try {
            logger.info("Login\nok");
        } finally {
            LogContext.clear();
        }
        check(LogContext.snapshot().isEmpty(), "MDC should be cleared");

        List<String> lines = mem.snapshotLines();
        check(lines.size() == 1, "Expected 1 JSON log line");
        String json = lines.get(0);
        check(json.contains("\"level\":\"INFO\""), "JSON should contain level");
        check(json.contains("\"traceId\":\"req-99\""), "JSON should contain traceId");
        check(json.contains("alice\\\"dev"), "JSON should escape quotes");
        check(json.contains("Login\\nok"), "JSON should escape newlines");
    }

    private static void testHierarchicalInheritanceAndAdditivity() {
        LoggerManager manager = new LoggerManager();
        InMemoryAppender rootSink = new InMemoryAppender("root", new PlainTextFormatter(), LogLevel.TRACE, 50);
        InMemoryAppender childSink = new InMemoryAppender("child", new PlainTextFormatter(), LogLevel.TRACE, 50);
        manager.getRootLogger().addAppender(rootSink);
        manager.getRootLogger().setLevel(LogLevel.INFO);

        Logger parent = manager.getLogger("com.acme");
        parent.setLevel(LogLevel.DEBUG);
        Logger child = manager.getLogger("com.acme.orders");
        child.addAppender(childSink);

        // Child inherits DEBUG from com.acme; additive=true propagates to root too
        child.debug("order validated");
        check(childSink.size() == 1, "Child sink should receive DEBUG");
        check(rootSink.size() == 1, "Root sink should receive additive DEBUG");

        // Disable additivity on child
        child.setAdditive(false);
        child.info("isolated");
        check(childSink.size() == 2, "Child sink should have 2 records");
        check(rootSink.size() == 1, "Root sink should still have 1 record");
    }

    private static void testFileAppenderAndAsyncFlushShutdown() throws Exception {
        Path tempDir = Files.createTempDirectory("logging_framework_test_");
        Path logFile = tempDir.resolve("app.log");
        try {
            FileAppender fileAppender = new FileAppender("file", new PlainTextFormatter(), LogLevel.INFO, logFile);
            InMemoryAppender memAppender = new InMemoryAppender("mem", new PlainTextFormatter(), LogLevel.INFO, 200);
            AsyncAppender async = new AsyncAppender(
                    "main-async",
                    List.of(fileAppender, memAppender),
                    64,
                    OverflowPolicy.BLOCK_WITH_TIMEOUT_THEN_CALLER_RUNS,
                    500);

            LoggerManager manager = new LoggerManager();
            manager.getRootLogger().addAppender(async);
            Logger logger = manager.getLogger("com.acme.async");

            for (int i = 0; i < 50; i++) {
                logger.info("event-" + i);
            }
            async.flush();
            check(memAppender.size() == 50, "Expected 50 flushed records, got " + memAppender.size());

            List<String> fileLines = Files.readAllLines(logFile, StandardCharsets.UTF_8);
            check(fileLines.size() == 50, "Expected 50 lines in log file, got " + fileLines.size());

            manager.shutdown();
            check(fileAppender.isClosed(), "Delegate file appender should be closed on shutdown");
        } finally {
            Files.deleteIfExists(logFile);
            Files.deleteIfExists(tempDir);
        }
    }

    private static void testAsyncOverflowPolicies() throws Exception {
        // Slow delegate to force bounded queue saturation
        CountDownLatch gate = new CountDownLatch(1);
        AtomicLong delivered = new AtomicLong();
        LogAppender slowSink = new LogAppender() {
            @Override
            public String name() { return "slow"; }

            @Override
            public void append(LogRecord record) {
                try {
                    gate.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                delivered.incrementAndGet();
            }
        };

        AsyncAppender dropNewest = new AsyncAppender("drop", List.of(slowSink), 2, OverflowPolicy.DROP_NEWEST, 0);
        LogRecord sample = new LogRecord(Instant.now(), LogLevel.INFO, "test", "main", "m", null, null);
        for (int i = 0; i < 20; i++) {
            dropNewest.append(sample);
        }
        check(dropNewest.getDroppedCount() >= 17, "Expected >= 17 dropped under DROP_NEWEST, got " + dropNewest.getDroppedCount());
        gate.countDown();
        dropNewest.close();
        check(delivered.get() + dropNewest.getDroppedCount() == 20, "Delivered + dropped should equal 20");
    }

    private static void testHighConcurrencyLogging() throws Exception {
        InMemoryAppender mem = new InMemoryAppender("conc", new PlainTextFormatter(), LogLevel.TRACE, 5000);
        AsyncAppender async = new AsyncAppender(
                "conc-async",
                List.of(mem),
                128,
                OverflowPolicy.CALLER_RUNS,
                50);

        LoggerManager manager = new LoggerManager();
        manager.getRootLogger().setLevel(LogLevel.INFO);
        manager.getRootLogger().addAppender(async);

        // Filter out messages containing "NOISE"
        manager.getRootLogger().addFilter(r -> !r.message().contains("NOISE"));

        int threads = 12;
        int perThread = 200;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int t = 0; t < threads; t++) {
            final int tid = t;
            pool.submit(() -> {
                try {
                    start.await();
                    Logger log = manager.getLogger("com.acme.worker." + tid);
                    for (int i = 0; i < perThread; i++) {
                        log.info("msg-" + tid + "-" + i);
                        log.info("NOISE-" + i); // filtered out
                        log.debug("debug-ignored"); // below INFO
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        start.countDown();
        check(done.await(10, TimeUnit.SECONDS), "Concurrent logging did not finish in time");
        async.flush();

        int expected = threads * perThread;
        check(mem.size() == expected, "Expected exactly " + expected + " records, got " + mem.size());
        manager.shutdown();
        pool.shutdownNow();
    }
}
