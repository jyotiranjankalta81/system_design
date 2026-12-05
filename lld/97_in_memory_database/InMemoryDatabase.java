import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe In-Memory Relational/Document Database supporting:
 * - Typed Schemas, NOT NULL, Primary Key, and UNIQUE constraints
 * - Secondary HashIndex (O(1) equality) and BTreeIndex (O(log N) equality & range queries)
 * - Composable Specification Filters (AND / OR / NOT / eq / range) with index-aware query planning
 * - Explicit Transactions (BEGIN, COMMIT, ROLLBACK) with read-your-own-writes,
 *   optimistic row-version conflict detection, and deadlock-free canonical table lock ordering
 */
public class InMemoryDatabase {

    // ========================= Exceptions =========================

    public static class DatabaseException extends RuntimeException {
        public DatabaseException(String message) { super(message); }
    }

    public static class TableNotFoundException extends DatabaseException {
        public TableNotFoundException(String table) { super("Table not found: " + table); }
    }

    public static class TableAlreadyExistsException extends DatabaseException {
        public TableAlreadyExistsException(String table) { super("Table already exists: " + table); }
    }

    public static class SchemaValidationException extends DatabaseException {
        public SchemaValidationException(String message) { super(message); }
    }

    public static class ConstraintViolationException extends DatabaseException {
        public ConstraintViolationException(String message) { super(message); }
    }

    public static class TransactionConflictException extends DatabaseException {
        public TransactionConflictException(String message) { super(message); }
    }

    public static class InvalidTransactionStateException extends DatabaseException {
        public InvalidTransactionStateException(String message) { super(message); }
    }

    // ========================= Schema & Row =========================

    public enum DataType {
        INT {
            @Override public boolean isCompatible(Object v) { return v instanceof Integer; }
            @Override public int compare(Object a, Object b) { return Integer.compare((Integer) a, (Integer) b); }
        },
        LONG {
            @Override public boolean isCompatible(Object v) { return v instanceof Long; }
            @Override public int compare(Object a, Object b) { return Long.compare((Long) a, (Long) b); }
        },
        STRING {
            @Override public boolean isCompatible(Object v) { return v instanceof String; }
            @Override public int compare(Object a, Object b) { return ((String) a).compareTo((String) b); }
        },
        DOUBLE {
            @Override public boolean isCompatible(Object v) { return v instanceof Double; }
            @Override public int compare(Object a, Object b) { return Double.compare((Double) a, (Double) b); }
        },
        BOOLEAN {
            @Override public boolean isCompatible(Object v) { return v instanceof Boolean; }
            @Override public int compare(Object a, Object b) { return Boolean.compare((Boolean) a, (Boolean) b); }
        };

        public abstract boolean isCompatible(Object v);
        public abstract int compare(Object a, Object b);
    }

    public static final class Column {
        private final String name;
        private final DataType type;
        private final boolean nullable;
        private final boolean unique;
        private final boolean primaryKey;

        public Column(String name, DataType type, boolean nullable, boolean unique, boolean primaryKey) {
            this.name = Objects.requireNonNull(name, "column name");
            this.type = Objects.requireNonNull(type, "dataType");
            if (primaryKey && nullable) {
                throw new IllegalArgumentException("Primary key column cannot be nullable: " + name);
            }
            this.nullable = nullable;
            this.unique = unique || primaryKey;
            this.primaryKey = primaryKey;
        }

        public static Column primaryKey(String name, DataType type) {
            return new Column(name, type, false, true, true);
        }

        public static Column of(String name, DataType type, boolean nullable, boolean unique) {
            return new Column(name, type, nullable, unique, false);
        }

        public String getName() { return name; }
        public DataType getType() { return type; }
        public boolean isNullable() { return nullable; }
        public boolean isUnique() { return unique; }
        public boolean isPrimaryKey() { return primaryKey; }
    }

    public static final class Schema {
        private final Map<String, Column> columns;
        private final String primaryKeyColumn;

        public Schema(List<Column> columnList) {
            Objects.requireNonNull(columnList, "columnList");
            if (columnList.isEmpty()) {
                throw new IllegalArgumentException("Schema must contain at least one column");
            }
            Map<String, Column> map = new LinkedHashMap<>();
            String pk = null;
            for (Column col : columnList) {
                if (map.put(col.getName(), col) != null) {
                    throw new IllegalArgumentException("Duplicate column: " + col.getName());
                }
                if (col.isPrimaryKey()) {
                    if (pk != null) {
                        throw new IllegalArgumentException("Multiple primary keys not supported");
                    }
                    pk = col.getName();
                }
            }
            if (pk == null) {
                throw new IllegalArgumentException("Schema must define a primary key column");
            }
            this.columns = Collections.unmodifiableMap(map);
            this.primaryKeyColumn = pk;
        }

        public String getPrimaryKeyColumn() { return primaryKeyColumn; }

        public Column getColumn(String name) {
            Column col = columns.get(name);
            if (col == null) {
                throw new SchemaValidationException("Unknown column: " + name);
            }
            return col;
        }

        public Collection<Column> getColumns() { return columns.values(); }

        public Map<String, Object> normalizeAndValidate(Map<String, Object> input) {
            Objects.requireNonNull(input, "row values");
            for (String key : input.keySet()) {
                if (!columns.containsKey(key)) {
                    throw new SchemaValidationException("Unknown column in row: " + key);
                }
            }
            Map<String, Object> normalized = new LinkedHashMap<>();
            for (Column col : columns.values()) {
                Object val = input.get(col.getName());
                if (val == null) {
                    if (!col.isNullable()) {
                        throw new SchemaValidationException("Column '" + col.getName() + "' cannot be null");
                    }
                } else if (!col.getType().isCompatible(val)) {
                    throw new SchemaValidationException(
                            "Type mismatch for column '" + col.getName() + "': expected " + col.getType()
                            + ", got " + val.getClass().getSimpleName());
                }
                normalized.put(col.getName(), val);
            }
            return normalized;
        }
    }

    public static final class Row {
        private final Map<String, Object> values;
        private final long version;

        public Row(Map<String, Object> values, long version) {
            this.values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
            this.version = version;
        }

        public Object get(String column) { return values.get(column); }
        public Map<String, Object> asMap() { return values; }
        public long getVersion() { return version; }

        @Override
        public String toString() {
            return "Row{v=" + version + ", values=" + values + "}";
        }
    }

    // ========================= Secondary Indexes =========================

    public enum IndexType {
        HASH,
        BTREE
    }

    public interface SecondaryIndex {
        String getColumnName();
        IndexType getIndexType();
        boolean supportsRange();
        void add(Object value, Object primaryKey);
        void remove(Object value, Object primaryKey);
        Set<Object> lookupEquals(Object value);
        Set<Object> lookupRange(Object low, boolean lowInclusive, Object high, boolean highInclusive);
        void clear();
    }

    public static final class HashIndex implements SecondaryIndex {
        private final String columnName;
        private final Map<Object, Set<Object>> index = new HashMap<>();
        private final Set<Object> nullKeys = new LinkedHashSet<>();

        public HashIndex(String columnName) {
            this.columnName = Objects.requireNonNull(columnName, "columnName");
        }

        @Override public String getColumnName() { return columnName; }
        @Override public IndexType getIndexType() { return IndexType.HASH; }
        @Override public boolean supportsRange() { return false; }

        @Override
        public void add(Object value, Object primaryKey) {
            if (value == null) {
                nullKeys.add(primaryKey);
            } else {
                index.computeIfAbsent(value, k -> new LinkedHashSet<>()).add(primaryKey);
            }
        }

        @Override
        public void remove(Object value, Object primaryKey) {
            if (value == null) {
                nullKeys.remove(primaryKey);
            } else {
                Set<Object> pks = index.get(value);
                if (pks != null) {
                    pks.remove(primaryKey);
                    if (pks.isEmpty()) index.remove(value);
                }
            }
        }

        @Override
        public Set<Object> lookupEquals(Object value) {
            if (value == null) return new LinkedHashSet<>(nullKeys);
            Set<Object> pks = index.get(value);
            return pks == null ? Set.of() : new LinkedHashSet<>(pks);
        }

        @Override
        public Set<Object> lookupRange(Object low, boolean lowInclusive, Object high, boolean highInclusive) {
            throw new UnsupportedOperationException("HashIndex does not support range queries");
        }

        @Override
        public void clear() {
            index.clear();
            nullKeys.clear();
        }
    }

    public static final class BTreeIndex implements SecondaryIndex {
        private final String columnName;
        private final DataType dataType;
        private final TreeMap<Object, Set<Object>> tree;
        private final Set<Object> nullKeys = new LinkedHashSet<>();

        public BTreeIndex(String columnName, DataType dataType) {
            this.columnName = Objects.requireNonNull(columnName, "columnName");
            this.dataType = Objects.requireNonNull(dataType, "dataType");
            this.tree = new TreeMap<>(dataType::compare);
        }

        @Override public String getColumnName() { return columnName; }
        @Override public IndexType getIndexType() { return IndexType.BTREE; }
        @Override public boolean supportsRange() { return true; }

        @Override
        public void add(Object value, Object primaryKey) {
            if (value == null) {
                nullKeys.add(primaryKey);
            } else {
                tree.computeIfAbsent(value, k -> new LinkedHashSet<>()).add(primaryKey);
            }
        }

        @Override
        public void remove(Object value, Object primaryKey) {
            if (value == null) {
                nullKeys.remove(primaryKey);
            } else {
                Set<Object> pks = tree.get(value);
                if (pks != null) {
                    pks.remove(primaryKey);
                    if (pks.isEmpty()) tree.remove(value);
                }
            }
        }

        @Override
        public Set<Object> lookupEquals(Object value) {
            if (value == null) return new LinkedHashSet<>(nullKeys);
            Set<Object> pks = tree.get(value);
            return pks == null ? Set.of() : new LinkedHashSet<>(pks);
        }

        @Override
        public Set<Object> lookupRange(Object low, boolean lowInclusive, Object high, boolean highInclusive) {
            NavigableMap<Object, Set<Object>> view;
            if (low != null && high != null) {
                if (dataType.compare(low, high) > 0) return Set.of();
                view = tree.subMap(low, lowInclusive, high, highInclusive);
            } else if (low != null) {
                view = tree.tailMap(low, lowInclusive);
            } else if (high != null) {
                view = tree.headMap(high, highInclusive);
            } else {
                view = tree;
            }
            Set<Object> result = new LinkedHashSet<>();
            for (Set<Object> bucket : view.values()) {
                result.addAll(bucket);
            }
            return result;
        }

        @Override
        public void clear() {
            tree.clear();
            nullKeys.clear();
        }
    }

    // ========================= Filters (Specification Pattern) =========================

    public interface Filter {
        boolean matches(Row row, Schema schema);

        default Filter and(Filter other) { return new AndFilter(this, other); }
        default Filter or(Filter other) { return new OrFilter(this, other); }
        default Filter not() { return new NotFilter(this); }

        static Filter eq(String col, Object val) { return new EqFilter(col, val); }
        static Filter neq(String col, Object val) { return new EqFilter(col, val).not(); }
        static Filter gt(String col, Object val) { return new RangeFilter(col, val, false, null, false); }
        static Filter gte(String col, Object val) { return new RangeFilter(col, val, true, null, false); }
        static Filter lt(String col, Object val) { return new RangeFilter(col, null, false, val, false); }
        static Filter lte(String col, Object val) { return new RangeFilter(col, null, false, val, true); }
        static Filter between(String col, Object low, Object high) { return new RangeFilter(col, low, true, high, true); }
    }

    public static final class EqFilter implements Filter {
        final String column;
        final Object value;

        EqFilter(String column, Object value) {
            this.column = Objects.requireNonNull(column);
            this.value = value;
        }

        @Override
        public boolean matches(Row row, Schema schema) {
            schema.getColumn(column);
            return Objects.equals(row.get(column), value);
        }
    }

    public static final class RangeFilter implements Filter {
        final String column;
        final Object low;
        final boolean lowInclusive;
        final Object high;
        final boolean highInclusive;

        RangeFilter(String column, Object low, boolean lowInclusive, Object high, boolean highInclusive) {
            this.column = Objects.requireNonNull(column);
            this.low = low;
            this.lowInclusive = lowInclusive;
            this.high = high;
            this.highInclusive = highInclusive;
        }

        @Override
        public boolean matches(Row row, Schema schema) {
            Column col = schema.getColumn(column);
            Object v = row.get(column);
            if (v == null) return false;
            if (low != null) {
                int cmp = col.getType().compare(v, low);
                if (lowInclusive ? cmp < 0 : cmp <= 0) return false;
            }
            if (high != null) {
                int cmp = col.getType().compare(v, high);
                if (highInclusive ? cmp > 0 : cmp >= 0) return false;
            }
            return true;
        }
    }

    public static final class AndFilter implements Filter {
        final Filter left;
        final Filter right;

        AndFilter(Filter left, Filter right) {
            this.left = Objects.requireNonNull(left);
            this.right = Objects.requireNonNull(right);
        }

        @Override
        public boolean matches(Row row, Schema schema) {
            return left.matches(row, schema) && right.matches(row, schema);
        }
    }

    public static final class OrFilter implements Filter {
        final Filter left;
        final Filter right;

        OrFilter(Filter left, Filter right) {
            this.left = Objects.requireNonNull(left);
            this.right = Objects.requireNonNull(right);
        }

        @Override
        public boolean matches(Row row, Schema schema) {
            return left.matches(row, schema) || right.matches(row, schema);
        }
    }

    public static final class NotFilter implements Filter {
        final Filter inner;

        NotFilter(Filter inner) {
            this.inner = Objects.requireNonNull(inner);
        }

        @Override
        public boolean matches(Row row, Schema schema) {
            return !inner.matches(row, schema);
        }
    }

    // ========================= Table =========================

    public static final class Table {
        private final String name;
        private final Schema schema;
        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
        private final Map<Object, Row> rows = new LinkedHashMap<>();
        private final Map<String, SecondaryIndex> indexes = new HashMap<>();
        private final AtomicLong indexHitCount = new AtomicLong(0L);
        private final AtomicLong fullScanCount = new AtomicLong(0L);

        public Table(String name, Schema schema) {
            this.name = Objects.requireNonNull(name, "table name");
            this.schema = Objects.requireNonNull(schema, "schema");
            // Automatically create HashIndex for all non-PK unique columns to enforce O(1) uniqueness
            for (Column col : schema.getColumns()) {
                if (col.isUnique() && !col.isPrimaryKey()) {
                    indexes.put(col.getName(), new HashIndex(col.getName()));
                }
            }
        }

        public String getName() { return name; }
        public Schema getSchema() { return schema; }
        public long getIndexHitCount() { return indexHitCount.get(); }
        public long getFullScanCount() { return fullScanCount.get(); }

        public void createIndex(String columnName, IndexType type) {
            Column col = schema.getColumn(columnName);
            if (col.isPrimaryKey()) {
                return; // Primary key is already O(1) in primary map
            }
            rwLock.writeLock().lock();
            try {
                SecondaryIndex idx = type == IndexType.BTREE
                        ? new BTreeIndex(columnName, col.getType())
                        : new HashIndex(columnName);
                for (Map.Entry<Object, Row> entry : rows.entrySet()) {
                    idx.add(entry.getValue().get(columnName), entry.getKey());
                }
                indexes.put(columnName, idx);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public Optional<Row> getByPk(Object pk) {
            rwLock.readLock().lock();
            try {
                return Optional.ofNullable(rows.get(pk));
            } finally {
                rwLock.readLock().unlock();
            }
        }

        public List<Row> select(Filter filter) {
            rwLock.readLock().lock();
            try {
                if (filter == null) {
                    fullScanCount.incrementAndGet();
                    return new ArrayList<>(rows.values());
                }
                Set<Object> candidatePks = tryPlanWithIndex(filter);
                if (candidatePks != null) {
                    indexHitCount.incrementAndGet();
                    List<Row> results = new ArrayList<>();
                    for (Object pk : candidatePks) {
                        Row r = rows.get(pk);
                        if (r != null && filter.matches(r, schema)) {
                            results.add(r);
                        }
                    }
                    return results;
                }
                fullScanCount.incrementAndGet();
                List<Row> results = new ArrayList<>();
                for (Row r : rows.values()) {
                    if (filter.matches(r, schema)) {
                        results.add(r);
                    }
                }
                return results;
            } finally {
                rwLock.readLock().unlock();
            }
        }

        private Set<Object> tryPlanWithIndex(Filter filter) {
            if (filter instanceof EqFilter eq) {
                if (eq.column.equals(schema.getPrimaryKeyColumn())) {
                    return rows.containsKey(eq.value) ? Set.of(eq.value) : Set.of();
                }
                SecondaryIndex idx = indexes.get(eq.column);
                if (idx != null) {
                    return idx.lookupEquals(eq.value);
                }
            } else if (filter instanceof RangeFilter rf) {
                SecondaryIndex idx = indexes.get(rf.column);
                if (idx != null && idx.supportsRange()) {
                    return idx.lookupRange(rf.low, rf.lowInclusive, rf.high, rf.highInclusive);
                }
            } else if (filter instanceof AndFilter af) {
                Set<Object> leftPks = tryPlanWithIndex(af.left);
                Set<Object> rightPks = tryPlanWithIndex(af.right);
                if (leftPks != null && rightPks != null) {
                    Set<Object> intersection = new LinkedHashSet<>(leftPks);
                    intersection.retainAll(rightPks);
                    return intersection;
                }
                return leftPks != null ? leftPks : rightPks;
            } else if (filter instanceof OrFilter of) {
                Set<Object> leftPks = tryPlanWithIndex(of.left);
                Set<Object> rightPks = tryPlanWithIndex(of.right);
                if (leftPks != null && rightPks != null) {
                    Set<Object> union = new LinkedHashSet<>(leftPks);
                    union.addAll(rightPks);
                    return union;
                }
            }
            return null;
        }

        // Package-private locked helpers used by both auto-commit and Transaction commit

        Row insertCommitted(Map<String, Object> rawValues) {
            Map<String, Object> normalized = schema.normalizeAndValidate(rawValues);
            Object pk = normalized.get(schema.getPrimaryKeyColumn());
            if (rows.containsKey(pk)) {
                throw new ConstraintViolationException("Duplicate primary key '" + pk + "' in table '" + name + "'");
            }
            checkUniqueConstraints(normalized, null);
            Row newRow = new Row(normalized, 1L);
            rows.put(pk, newRow);
            for (SecondaryIndex idx : indexes.values()) {
                idx.add(newRow.get(idx.getColumnName()), pk);
            }
            return newRow;
        }

        Row updateCommitted(Object pk, Map<String, Object> updatedFields) {
            Row existing = rows.get(pk);
            if (existing == null) {
                throw new DatabaseException("Row not found for primary key '" + pk + "' in table '" + name + "'");
            }
            Map<String, Object> merged = new LinkedHashMap<>(existing.asMap());
            for (Map.Entry<String, Object> e : updatedFields.entrySet()) {
                if (e.getKey().equals(schema.getPrimaryKeyColumn()) && !Objects.equals(e.getValue(), pk)) {
                    throw new ConstraintViolationException("Cannot mutate primary key column");
                }
                merged.put(e.getKey(), e.getValue());
            }
            Map<String, Object> normalized = schema.normalizeAndValidate(merged);
            checkUniqueConstraints(normalized, pk);

            for (SecondaryIndex idx : indexes.values()) {
                idx.remove(existing.get(idx.getColumnName()), pk);
            }
            Row newRow = new Row(normalized, existing.getVersion() + 1);
            rows.put(pk, newRow);
            for (SecondaryIndex idx : indexes.values()) {
                idx.add(newRow.get(idx.getColumnName()), pk);
            }
            return newRow;
        }

        Row deleteCommitted(Object pk) {
            Row existing = rows.remove(pk);
            if (existing == null) {
                throw new DatabaseException("Row not found for primary key '" + pk + "' in table '" + name + "'");
            }
            for (SecondaryIndex idx : indexes.values()) {
                idx.remove(existing.get(idx.getColumnName()), pk);
            }
            return existing;
        }

        private void checkUniqueConstraints(Map<String, Object> candidate, Object selfPk) {
            for (Column col : schema.getColumns()) {
                if (col.isUnique() && !col.isPrimaryKey()) {
                    Object val = candidate.get(col.getName());
                    if (val == null) continue; // SQL NULLs do not violate UNIQUE
                    SecondaryIndex idx = indexes.get(col.getName());
                    Set<Object> matches = idx.lookupEquals(val);
                    for (Object matchPk : matches) {
                        if (!Objects.equals(matchPk, selfPk)) {
                            throw new ConstraintViolationException(
                                    "Unique constraint violated on " + name + "." + col.getName() + " = " + val);
                        }
                    }
                }
            }
        }

        int size() {
            rwLock.readLock().lock();
            try {
                return rows.size();
            } finally {
                rwLock.readLock().unlock();
            }
        }
    }

    // ========================= Transactions (Write Buffer + OCC + Undo Safeguard) =========================

    public enum TransactionStatus {
        ACTIVE,
        COMMITTED,
        ROLLED_BACK
    }

    private enum OpType {
        INSERT,
        UPDATE,
        DELETE
    }

    private static final class StagedOp {
        final OpType type;
        final Object pk;
        final Map<String, Object> values; // full normalized row for INSERT/UPDATE; null for DELETE

        StagedOp(OpType type, Object pk, Map<String, Object> values) {
            this.type = type;
            this.pk = pk;
            this.values = values;
        }
    }

    private record UndoEntry(Table table, Object pk, Row previousRow) {}

    public static final class Transaction {
        private final String txId = UUID.randomUUID().toString();
        private final InMemoryDatabase db;
        private TransactionStatus status = TransactionStatus.ACTIVE;
        private final Map<String, Map<Object, StagedOp>> stagedByTable = new HashMap<>();
        private final Map<String, Map<Object, Long>> observedVersions = new HashMap<>();

        Transaction(InMemoryDatabase db) {
            this.db = db;
        }

        public String getTxId() { return txId; }
        public TransactionStatus getStatus() { return status; }

        private void ensureActive() {
            if (status != TransactionStatus.ACTIVE) {
                throw new InvalidTransactionStateException("Transaction " + txId + " is already " + status);
            }
        }

        public Optional<Row> getByPk(String tableName, Object pk) {
            ensureActive();
            Table table = db.getTable(tableName);
            StagedOp staged = stagedByTable.getOrDefault(tableName, Map.of()).get(pk);
            if (staged != null) {
                if (staged.type == OpType.DELETE) {
                    return Optional.empty();
                }
                return Optional.of(new Row(staged.values, -1L));
            }
            table.rwLock.readLock().lock();
            try {
                Row committed = table.rows.get(pk);
                recordObservedVersion(tableName, pk, committed == null ? 0L : committed.getVersion());
                return Optional.ofNullable(committed);
            } finally {
                table.rwLock.readLock().unlock();
            }
        }

        public List<Row> select(String tableName, Filter filter) {
            ensureActive();
            Table table = db.getTable(tableName);
            Map<Object, StagedOp> staged = stagedByTable.getOrDefault(tableName, Map.of());
            List<Row> candidateRows = new ArrayList<>();
            table.rwLock.readLock().lock();
            try {
                for (Map.Entry<Object, Row> entry : table.rows.entrySet()) {
                    Object pk = entry.getKey();
                    Row committed = entry.getValue();
                    recordObservedVersion(tableName, pk, committed.getVersion());
                    StagedOp op = staged.get(pk);
                    if (op == null) {
                        candidateRows.add(committed);
                    } else if (op.type != OpType.DELETE) {
                        candidateRows.add(new Row(op.values, committed.getVersion()));
                    }
                }
            } finally {
                table.rwLock.readLock().unlock();
            }
            for (StagedOp op : staged.values()) {
                if (op.type == OpType.INSERT) {
                    candidateRows.add(new Row(op.values, 0L));
                }
            }
            if (filter == null) return candidateRows;
            List<Row> result = new ArrayList<>();
            for (Row r : candidateRows) {
                if (filter.matches(r, table.schema)) {
                    result.add(r);
                }
            }
            return result;
        }

        public void insert(String tableName, Map<String, Object> values) {
            ensureActive();
            Table table = db.getTable(tableName);
            Map<String, Object> normalized = table.schema.normalizeAndValidate(values);
            Object pk = normalized.get(table.schema.getPrimaryKeyColumn());

            Map<Object, StagedOp> tableStaged = stagedByTable.computeIfAbsent(tableName, k -> new LinkedHashMap<>());
            StagedOp existingStaged = tableStaged.get(pk);
            if (existingStaged != null && existingStaged.type != OpType.DELETE) {
                throw new ConstraintViolationException("Duplicate primary key '" + pk + "' in transaction buffer");
            }
            table.rwLock.readLock().lock();
            try {
                Row committed = table.rows.get(pk);
                if (!observedVersions.getOrDefault(tableName, Map.of()).containsKey(pk)) {
                    recordObservedVersion(tableName, pk, committed == null ? 0L : committed.getVersion());
                }
                if (committed != null && existingStaged == null) {
                    throw new ConstraintViolationException("Duplicate primary key '" + pk + "' in table '" + tableName + "'");
                }
            } finally {
                table.rwLock.readLock().unlock();
            }
            if (existingStaged != null && existingStaged.type == OpType.DELETE) {
                tableStaged.put(pk, new StagedOp(OpType.UPDATE, pk, normalized));
            } else {
                tableStaged.put(pk, new StagedOp(OpType.INSERT, pk, normalized));
            }
        }

        public void update(String tableName, Object pk, Map<String, Object> partialValues) {
            ensureActive();
            Table table = db.getTable(tableName);
            Map<Object, StagedOp> tableStaged = stagedByTable.computeIfAbsent(tableName, k -> new LinkedHashMap<>());
            StagedOp existingStaged = tableStaged.get(pk);

            Map<String, Object> baseValues;
            OpType nextType;
            if (existingStaged != null) {
                if (existingStaged.type == OpType.DELETE) {
                    throw new DatabaseException("Cannot update deleted row '" + pk + "'");
                }
                baseValues = new LinkedHashMap<>(existingStaged.values);
                nextType = existingStaged.type;
            } else {
                table.rwLock.readLock().lock();
                try {
                    Row committed = table.rows.get(pk);
                    if (committed == null) {
                        throw new DatabaseException("Row not found for primary key '" + pk + "'");
                    }
                    recordObservedVersion(tableName, pk, committed.getVersion());
                    baseValues = new LinkedHashMap<>(committed.asMap());
                    nextType = OpType.UPDATE;
                } finally {
                    table.rwLock.readLock().unlock();
                }
            }

            for (Map.Entry<String, Object> e : partialValues.entrySet()) {
                if (e.getKey().equals(table.schema.getPrimaryKeyColumn()) && !Objects.equals(e.getValue(), pk)) {
                    throw new ConstraintViolationException("Cannot mutate primary key column");
                }
                baseValues.put(e.getKey(), e.getValue());
            }
            Map<String, Object> normalized = table.schema.normalizeAndValidate(baseValues);
            tableStaged.put(pk, new StagedOp(nextType, pk, normalized));
        }

        public void delete(String tableName, Object pk) {
            ensureActive();
            Table table = db.getTable(tableName);
            Map<Object, StagedOp> tableStaged = stagedByTable.computeIfAbsent(tableName, k -> new LinkedHashMap<>());
            StagedOp existingStaged = tableStaged.get(pk);
            if (existingStaged != null) {
                if (existingStaged.type == OpType.DELETE) {
                    throw new DatabaseException("Row already deleted in transaction: " + pk);
                }
                if (existingStaged.type == OpType.INSERT) {
                    tableStaged.remove(pk);
                    return;
                }
                tableStaged.put(pk, new StagedOp(OpType.DELETE, pk, null));
                return;
            }
            table.rwLock.readLock().lock();
            try {
                Row committed = table.rows.get(pk);
                if (committed == null) {
                    throw new DatabaseException("Row not found for primary key '" + pk + "'");
                }
                recordObservedVersion(tableName, pk, committed.getVersion());
                tableStaged.put(pk, new StagedOp(OpType.DELETE, pk, null));
            } finally {
                table.rwLock.readLock().unlock();
            }
        }

        private void recordObservedVersion(String tableName, Object pk, long version) {
            observedVersions.computeIfAbsent(tableName, k -> new HashMap<>()).putIfAbsent(pk, version);
        }
    }

    // ========================= Database Facade =========================

    private final ConcurrentHashMap<String, Table> tables = new ConcurrentHashMap<>();

    public Table createTable(String name, Schema schema) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(schema, "schema");
        Table table = new Table(name, schema);
        if (tables.putIfAbsent(name, table) != null) {
            throw new TableAlreadyExistsException(name);
        }
        return table;
    }

    public boolean dropTable(String name) {
        return tables.remove(name) != null;
    }

    public Table getTable(String name) {
        Table t = tables.get(name);
        if (t == null) {
            throw new TableNotFoundException(name);
        }
        return t;
    }

    public void createIndex(String tableName, String columnName, IndexType type) {
        getTable(tableName).createIndex(columnName, type);
    }

    // Auto-commit convenience CRUD
    public Row insert(String tableName, Map<String, Object> values) {
        Table table = getTable(tableName);
        table.rwLock.writeLock().lock();
        try {
            return table.insertCommitted(values);
        } finally {
            table.rwLock.writeLock().unlock();
        }
    }

    public Row update(String tableName, Object pk, Map<String, Object> fields) {
        Table table = getTable(tableName);
        table.rwLock.writeLock().lock();
        try {
            return table.updateCommitted(pk, fields);
        } finally {
            table.rwLock.writeLock().unlock();
        }
    }

    public Row delete(String tableName, Object pk) {
        Table table = getTable(tableName);
        table.rwLock.writeLock().lock();
        try {
            return table.deleteCommitted(pk);
        } finally {
            table.rwLock.writeLock().unlock();
        }
    }

    public Optional<Row> getByPk(String tableName, Object pk) {
        return getTable(tableName).getByPk(pk);
    }

    public List<Row> select(String tableName, Filter filter) {
        return getTable(tableName).select(filter);
    }

    // Explicit Transactions
    public Transaction beginTransaction() {
        return new Transaction(this);
    }

    public void commit(Transaction tx) {
        tx.ensureActive();
        if (tx.stagedByTable.isEmpty()) {
            tx.status = TransactionStatus.COMMITTED;
            return;
        }

        // Deadlock prevention: lock all touched tables in canonical sorted order
        Set<String> touchedTableNames = new HashSet<>(tx.stagedByTable.keySet());
        touchedTableNames.addAll(tx.observedVersions.keySet());
        List<String> sortedNames = new ArrayList<>(touchedTableNames);
        Collections.sort(sortedNames);

        List<Table> lockedTables = new ArrayList<>(sortedNames.size());
        for (String tableName : sortedNames) {
            Table t = getTable(tableName);
            t.rwLock.writeLock().lock();
            lockedTables.add(t);
        }

        List<UndoEntry> undoLog = new ArrayList<>();
        try {
            // Phase 1: Optimistic Concurrency Control check across all observed rows
            for (Map.Entry<String, Map<Object, Long>> tableObs : tx.observedVersions.entrySet()) {
                Table t = getTable(tableObs.getKey());
                for (Map.Entry<Object, Long> rowObs : tableObs.getValue().entrySet()) {
                    Row current = t.rows.get(rowObs.getKey());
                    long currentVersion = current == null ? 0L : current.getVersion();
                    if (currentVersion != rowObs.getValue()) {
                        throw new TransactionConflictException(
                                "Concurrent modification detected on " + t.name + "[" + rowObs.getKey()
                                + "]: expected v" + rowObs.getValue() + ", found v" + currentVersion);
                    }
                }
            }

            // Phase 2: Apply staged mutations with undo log for atomic rollback on constraint violation
            for (String tableName : sortedNames) {
                Map<Object, StagedOp> ops = tx.stagedByTable.get(tableName);
                if (ops == null || ops.isEmpty()) continue;
                Table t = getTable(tableName);
                for (StagedOp op : ops.values()) {
                    Row previous = t.rows.get(op.pk);
                    switch (op.type) {
                        case INSERT -> {
                            t.insertCommitted(op.values);
                            undoLog.add(new UndoEntry(t, op.pk, null));
                        }
                        case UPDATE -> {
                            t.updateCommitted(op.pk, op.values);
                            undoLog.add(new UndoEntry(t, op.pk, previous));
                        }
                        case DELETE -> {
                            t.deleteCommitted(op.pk);
                            undoLog.add(new UndoEntry(t, op.pk, previous));
                        }
                    }
                }
            }
            tx.status = TransactionStatus.COMMITTED;
        } catch (RuntimeException ex) {
            // Undo any mutations already applied in this commit attempt
            for (int i = undoLog.size() - 1; i >= 0; i--) {
                UndoEntry undo = undoLog.get(i);
                Row current = undo.table.rows.remove(undo.pk);
                if (current != null) {
                    for (SecondaryIndex idx : undo.table.indexes.values()) {
                        idx.remove(current.get(idx.getColumnName()), undo.pk);
                    }
                }
                if (undo.previousRow != null) {
                    undo.table.rows.put(undo.pk, undo.previousRow);
                    for (SecondaryIndex idx : undo.table.indexes.values()) {
                        idx.add(undo.previousRow.get(idx.getColumnName()), undo.pk);
                    }
                }
            }
            tx.status = TransactionStatus.ROLLED_BACK;
            throw ex;
        } finally {
            for (int i = lockedTables.size() - 1; i >= 0; i--) {
                lockedTables.get(i).rwLock.writeLock().unlock();
            }
        }
    }

    public void rollback(Transaction tx) {
        tx.ensureActive();
        tx.stagedByTable.clear();
        tx.observedVersions.clear();
        tx.status = TransactionStatus.ROLLED_BACK;
    }

    // ========================= Self-Test Suite =========================

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("FAILED: " + message);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("Running InMemoryDatabase tests...");
        testCrudAndConstraints();
        testSecondaryIndexesAndRangeQueries();
        testComplexAndOrNotFilters();
        testTransactionCommitAndRollback();
        testMultiTableRollbackOnConstraintViolation();
        testOptimisticConflictDetection();
        testConcurrentMultiTableTransfers();
        System.out.println("ALL InMemoryDatabase TESTS PASSED!");
    }

    private static InMemoryDatabase createUsersDb() {
        InMemoryDatabase db = new InMemoryDatabase();
        Schema schema = new Schema(List.of(
                Column.primaryKey("id", DataType.INT),
                Column.of("email", DataType.STRING, false, true),
                Column.of("dept", DataType.STRING, false, false),
                Column.of("salary", DataType.DOUBLE, false, false),
                Column.of("active", DataType.BOOLEAN, false, false)
        ));
        db.createTable("users", schema);
        return db;
    }

    private static void testCrudAndConstraints() {
        InMemoryDatabase db = createUsersDb();
        Row r1 = db.insert("users", Map.of(
                "id", 1, "email", "alice@acme.com", "dept", "ENG", "salary", 150_000.0, "active", true));
        check(r1.getVersion() == 1L, "Initial version should be 1");

        Row updated = db.update("users", 1, Map.of("salary", 165_000.0));
        check(updated.getVersion() == 2L, "Updated version should be 2");
        check((Double) db.getByPk("users", 1).orElseThrow().get("salary") == 165_000.0, "Updated salary mismatch");

        // Duplicate UNIQUE email must fail
        boolean uniqueFailed = false;
        try {
            db.insert("users", Map.of(
                    "id", 2, "email", "alice@acme.com", "dept", "SALES", "salary", 90_000.0, "active", true));
        } catch (ConstraintViolationException expected) {
            uniqueFailed = true;
        }
        check(uniqueFailed, "Duplicate email should violate unique constraint");

        // Type mismatch must fail
        boolean typeFailed = false;
        try {
            db.insert("users", Map.of(
                    "id", "not-an-int", "email", "bob@acme.com", "dept", "ENG", "salary", 100_000.0, "active", true));
        } catch (SchemaValidationException expected) {
            typeFailed = true;
        }
        check(typeFailed, "Type mismatch should fail schema validation");

        db.delete("users", 1);
        check(db.getByPk("users", 1).isEmpty(), "Deleted row must be gone");
    }

    private static void testSecondaryIndexesAndRangeQueries() {
        InMemoryDatabase db = createUsersDb();
        db.createIndex("users", "dept", IndexType.HASH);
        db.createIndex("users", "salary", IndexType.BTREE);

        db.insert("users", Map.of("id", 1, "email", "a@x.com", "dept", "ENG", "salary", 120_000.0, "active", true));
        db.insert("users", Map.of("id", 2, "email", "b@x.com", "dept", "ENG", "salary", 180_000.0, "active", true));
        db.insert("users", Map.of("id", 3, "email", "c@x.com", "dept", "HR", "salary", 95_000.0, "active", false));
        db.insert("users", Map.of("id", 4, "email", "d@x.com", "dept", "SALES", "salary", 140_000.0, "active", true));

        Table users = db.getTable("users");
        List<Row> eng = db.select("users", Filter.eq("dept", "ENG"));
        check(eng.size() == 2 && users.getIndexHitCount() == 1, "HashIndex should serve dept equality query");

        List<Row> midRange = db.select("users", Filter.between("salary", 110_000.0, 150_000.0));
        check(midRange.size() == 2 && users.getIndexHitCount() == 2, "BTreeIndex should serve salary range query");

        // Update indexed column and confirm index stays consistent
        db.update("users", 1, Map.of("salary", 200_000.0));
        List<Row> highPaid = db.select("users", Filter.gte("salary", 180_000.0));
        check(highPaid.size() == 2, "Updated salary should reflect in BTreeIndex");
    }

    private static void testComplexAndOrNotFilters() {
        InMemoryDatabase db = createUsersDb();
        db.createIndex("users", "dept", IndexType.HASH);
        db.createIndex("users", "salary", IndexType.BTREE);

        db.insert("users", Map.of("id", 1, "email", "a@x.com", "dept", "ENG", "salary", 150_000.0, "active", true));
        db.insert("users", Map.of("id", 2, "email", "b@x.com", "dept", "ENG", "salary", 90_000.0, "active", false));
        db.insert("users", Map.of("id", 3, "email", "c@x.com", "dept", "SALES", "salary", 160_000.0, "active", true));

        Filter f = Filter.eq("dept", "ENG").and(Filter.gt("salary", 100_000.0))
                .or(Filter.eq("dept", "SALES").and(Filter.eq("active", true)));
        List<Row> matched = db.select("users", f);
        check(matched.size() == 2, "Expected 2 rows for (ENG & >100k) OR (SALES & active)");

        List<Row> inactive = db.select("users", Filter.eq("active", true).not());
        check(inactive.size() == 1 && (Integer) inactive.get(0).get("id") == 2, "NOT filter mismatch");
    }

    private static void testTransactionCommitAndRollback() {
        InMemoryDatabase db = createUsersDb();
        db.createIndex("users", "dept", IndexType.HASH);
        db.insert("users", Map.of("id", 1, "email", "a@x.com", "dept", "ENG", "salary", 100_000.0, "active", true));

        Transaction tx1 = db.beginTransaction();
        tx1.insert("users", Map.of("id", 2, "email", "b@x.com", "dept", "HR", "salary", 80_000.0, "active", true));
        tx1.update("users", 1, Map.of("salary", 110_000.0));
        // Read-your-own-writes inside tx1
        check((Double) tx1.getByPk("users", 1).orElseThrow().get("salary") == 110_000.0, "Read-your-own-writes failed");
        check(tx1.getByPk("users", 2).isPresent(), "Staged insert visible inside tx1");
        // Committed DB still untouched before commit
        check(db.getByPk("users", 2).isEmpty(), "Uncommitted insert must not leak outside tx1");

        db.rollback(tx1);
        check(db.getByPk("users", 2).isEmpty(), "Rolled back insert must not exist");
        check((Double) db.getByPk("users", 1).orElseThrow().get("salary") == 100_000.0, "Rolled back update must revert");

        Transaction tx2 = db.beginTransaction();
        tx2.insert("users", Map.of("id", 2, "email", "b@x.com", "dept", "HR", "salary", 80_000.0, "active", true));
        tx2.update("users", 1, Map.of("salary", 125_000.0));
        db.commit(tx2);

        check(db.getByPk("users", 2).isPresent(), "Committed insert must persist");
        check((Double) db.getByPk("users", 1).orElseThrow().get("salary") == 125_000.0, "Committed update must persist");
        check(db.select("users", Filter.eq("dept", "HR")).size() == 1, "Secondary index must reflect committed insert");
    }

    private static void testMultiTableRollbackOnConstraintViolation() {
        InMemoryDatabase db = new InMemoryDatabase();
        db.createTable("accounts", new Schema(List.of(
                Column.primaryKey("id", DataType.INT),
                Column.of("balance", DataType.INT, false, false)
        )));
        db.createTable("audit", new Schema(List.of(
                Column.primaryKey("id", DataType.INT),
                Column.of("ref", DataType.STRING, false, true)
        )));
        db.insert("accounts", Map.of("id", 1, "balance", 500));
        db.insert("audit", Map.of("id", 1, "ref", "DUP_REF"));

        Transaction tx = db.beginTransaction();
        tx.update("accounts", 1, Map.of("balance", 400));
        // Triggers UNIQUE constraint violation in 'audit' during commit
        tx.insert("audit", Map.of("id", 2, "ref", "DUP_REF"));

        boolean failed = false;
        try {
            db.commit(tx);
        } catch (ConstraintViolationException expected) {
            failed = true;
        }
        check(failed, "Commit should fail on unique violation in second table");
        check((Integer) db.getByPk("accounts", 1).orElseThrow().get("balance") == 500,
                "Undo log must revert 'accounts' update when 'audit' fails during commit");
        check(tx.getStatus() == TransactionStatus.ROLLED_BACK, "Tx status should be ROLLED_BACK");
    }

    private static void testOptimisticConflictDetection() {
        InMemoryDatabase db = createUsersDb();
        db.insert("users", Map.of("id", 1, "email", "a@x.com", "dept", "ENG", "salary", 100_000.0, "active", true));

        Transaction tx1 = db.beginTransaction();
        Transaction tx2 = db.beginTransaction();

        tx1.update("users", 1, Map.of("salary", 110_000.0));
        tx2.update("users", 1, Map.of("salary", 120_000.0));

        db.commit(tx1);
        boolean conflictDetected = false;
        try {
            db.commit(tx2);
        } catch (TransactionConflictException expected) {
            conflictDetected = true;
        }
        check(conflictDetected, "Second concurrent writer must fail with TransactionConflictException");
        check((Double) db.getByPk("users", 1).orElseThrow().get("salary") == 110_000.0,
                "First writer's salary must remain intact");
    }

    private static void testConcurrentMultiTableTransfers() throws Exception {
        InMemoryDatabase db = new InMemoryDatabase();
        db.createTable("checking", new Schema(List.of(
                Column.primaryKey("id", DataType.INT),
                Column.of("balance", DataType.INT, false, false)
        )));
        db.createTable("savings", new Schema(List.of(
                Column.primaryKey("id", DataType.INT),
                Column.of("balance", DataType.INT, false, false)
        )));

        int accounts = 6;
        int initialBalance = 1_000;
        for (int i = 0; i < accounts; i++) {
            db.insert("checking", Map.of("id", i, "balance", initialBalance));
            db.insert("savings", Map.of("id", i, "balance", initialBalance));
        }
        int expectedTotal = accounts * 2 * initialBalance;

        int threads = 12;
        int opsPerThread = 50;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger commits = new AtomicInteger(0);
        AtomicInteger conflicts = new AtomicInteger(0);

        for (int t = 0; t < threads; t++) {
            final int tid = t;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int op = 0; op < opsPerThread; op++) {
                        int acct = (tid + op) % accounts;
                        boolean checkingToSavings = ((tid + op) % 2 == 0);
                        Transaction tx = db.beginTransaction();
                        try {
                            int chk = (Integer) tx.getByPk("checking", acct).orElseThrow().get("balance");
                            int sav = (Integer) tx.getByPk("savings", acct).orElseThrow().get("balance");
                            if (checkingToSavings) {
                                tx.update("checking", acct, Map.of("balance", chk - 10));
                                tx.update("savings", acct, Map.of("balance", sav + 10));
                            } else {
                                tx.update("savings", acct, Map.of("balance", sav - 10));
                                tx.update("checking", acct, Map.of("balance", chk + 10));
                            }
                            db.commit(tx);
                            commits.incrementAndGet();
                        } catch (TransactionConflictException conflict) {
                            conflicts.incrementAndGet();
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        check(done.await(15, TimeUnit.SECONDS), "Concurrent transfer threads must finish without deadlock");
        pool.shutdown();

        int total = 0;
        for (Row r : db.select("checking", null)) total += (Integer) r.get("balance");
        for (Row r : db.select("savings", null)) total += (Integer) r.get("balance");
        check(total == expectedTotal, "Conservation of money violated! Expected " + expectedTotal + ", got " + total);
        check(commits.get() > 0, "Expected successful concurrent commits, got " + commits.get());
        System.out.println("  [Concurrency stats] commits=" + commits.get() + ", optimistic conflicts=" + conflicts.get());
    }
}
