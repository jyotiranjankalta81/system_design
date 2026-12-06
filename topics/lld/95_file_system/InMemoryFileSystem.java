import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Thread-safe In-Memory File System (LLD 95):
 * - Composite Pattern: FileSystemNode -> FileNode, DirectoryNode
 * - Specification Pattern: Composable NodeFilter for recursive find()
 * - Full POSIX-like operations: mkdir (-p), writeFile (overwrite/append), readFile, ls, rm (-r), mv, du
 * - TreeMap keeps directory children sorted; ReentrantReadWriteLock allows parallel reads & safe writes
 */
public class InMemoryFileSystem {

    // ========================== Exceptions ==========================

    public static class FileSystemException extends RuntimeException {
        public FileSystemException(String message) { super(message); }
    }

    public static class PathNotFoundException extends FileSystemException {
        public PathNotFoundException(String message) { super(message); }
    }

    public static class PathAlreadyExistsException extends FileSystemException {
        public PathAlreadyExistsException(String message) { super(message); }
    }

    public static class DirectoryNotEmptyException extends FileSystemException {
        public DirectoryNotEmptyException(String message) { super(message); }
    }

    // ========================== Composite Hierarchy ==========================

    public static abstract class FileSystemNode {
        protected String name;
        protected DirectoryNode parent;
        protected final Instant createdAt;
        protected Instant updatedAt;

        protected FileSystemNode(String name, DirectoryNode parent) {
            this.name = Objects.requireNonNull(name, "name");
            this.parent = parent;
            this.createdAt = Instant.now();
            this.updatedAt = this.createdAt;
        }

        public String getName() { return name; }
        public DirectoryNode getParent() { return parent; }
        public Instant getCreatedAt() { return createdAt; }
        public Instant getUpdatedAt() { return updatedAt; }

        public abstract boolean isDirectory();
        public abstract long getSize();
    }

    public static final class FileNode extends FileSystemNode {
        private final StringBuilder content = new StringBuilder();

        public FileNode(String name, DirectoryNode parent) {
            super(name, parent);
        }

        public void write(String data, boolean append) {
            if (!append) {
                content.setLength(0);
            }
            content.append(data);
            this.updatedAt = Instant.now();
        }

        public String read() {
            return content.toString();
        }

        @Override
        public boolean isDirectory() {
            return false;
        }

        @Override
        public long getSize() {
            return content.toString().getBytes(StandardCharsets.UTF_8).length;
        }
    }

    public static final class DirectoryNode extends FileSystemNode {
        private final TreeMap<String, FileSystemNode> children = new TreeMap<>();

        public DirectoryNode(String name, DirectoryNode parent) {
            super(name, parent);
        }

        public FileSystemNode getChild(String childName) {
            return children.get(childName);
        }

        public void putChild(FileSystemNode node) {
            children.put(node.getName(), node);
            node.parent = this;
            this.updatedAt = Instant.now();
        }

        public FileSystemNode removeChild(String childName) {
            FileSystemNode removed = children.remove(childName);
            if (removed != null) {
                removed.parent = null;
                this.updatedAt = Instant.now();
            }
            return removed;
        }

        public boolean isEmpty() {
            return children.isEmpty();
        }

        public List<String> listNames() {
            return new ArrayList<>(children.keySet());
        }

        public Map<String, FileSystemNode> getChildrenView() {
            return Collections.unmodifiableMap(children);
        }

        @Override
        public boolean isDirectory() {
            return true;
        }

        @Override
        public long getSize() {
            long total = 0;
            for (FileSystemNode child : children.values()) {
                total += child.getSize();
            }
            return total;
        }
    }

    // ========================== Specification Filter ==========================

    @FunctionalInterface
    public interface NodeFilter {
        boolean matches(String fullPath, FileSystemNode node);

        default NodeFilter and(NodeFilter other) {
            return (p, n) -> this.matches(p, n) && other.matches(p, n);
        }

        default NodeFilter or(NodeFilter other) {
            return (p, n) -> this.matches(p, n) || other.matches(p, n);
        }

        default NodeFilter not() {
            return (p, n) -> !this.matches(p, n);
        }

        static NodeFilter filesOnly() {
            return (p, n) -> !n.isDirectory();
        }

        static NodeFilter directoriesOnly() {
            return (p, n) -> n.isDirectory();
        }

        static NodeFilter byExtension(String ext) {
            String normalized = ext.startsWith(".") ? ext : "." + ext;
            return (p, n) -> !n.isDirectory() && n.getName().endsWith(normalized);
        }

        static NodeFilter minSize(long bytes) {
            return (p, n) -> !n.isDirectory() && n.getSize() >= bytes;
        }

        static NodeFilter nameContains(String substr) {
            return (p, n) -> n.getName().contains(substr);
        }
    }

    // ========================== FileSystem Service ==========================

    public static final class FileSystemService {
        private final DirectoryNode root = new DirectoryNode("", null);
        private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();

        public void mkdir(String path, boolean recursive) {
            List<String> parts = parsePath(path);
            if (parts.isEmpty()) {
                if (!recursive) {
                    throw new PathAlreadyExistsException("Root directory already exists");
                }
                return;
            }
            rwLock.writeLock().lock();
            try {
                DirectoryNode curr = root;
                for (int i = 0; i < parts.size(); i++) {
                    String segment = parts.get(i);
                    boolean isLast = (i == parts.size() - 1);
                    FileSystemNode next = curr.getChild(segment);
                    if (next == null) {
                        if (!isLast && !recursive) {
                            throw new PathNotFoundException("Missing parent directory: " + segment);
                        }
                        DirectoryNode created = new DirectoryNode(segment, curr);
                        curr.putChild(created);
                        curr = created;
                    } else {
                        if (!next.isDirectory()) {
                            throw new FileSystemException("Path component is a file: " + segment);
                        }
                        if (isLast && !recursive) {
                            throw new PathAlreadyExistsException("Directory already exists: " + path);
                        }
                        curr = (DirectoryNode) next;
                    }
                }
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void writeFile(String path, String content, boolean append) {
            Objects.requireNonNull(content, "content");
            List<String> parts = parsePath(path);
            if (parts.isEmpty()) {
                throw new FileSystemException("Cannot write to root directory");
            }
            rwLock.writeLock().lock();
            try {
                DirectoryNode parent = resolveParentDirectory(parts, true);
                String fileName = parts.get(parts.size() - 1);
                FileSystemNode existing = parent.getChild(fileName);
                if (existing != null && existing.isDirectory()) {
                    throw new FileSystemException("Cannot write to a directory: " + path);
                }
                FileNode file;
                if (existing == null) {
                    file = new FileNode(fileName, parent);
                    parent.putChild(file);
                } else {
                    file = (FileNode) existing;
                }
                file.write(content, append);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public String readFile(String path) {
            rwLock.readLock().lock();
            try {
                FileSystemNode node = resolveNode(parsePath(path));
                if (node.isDirectory()) {
                    throw new FileSystemException("Cannot read a directory: " + path);
                }
                return ((FileNode) node).read();
            } finally {
                rwLock.readLock().unlock();
            }
        }

        public List<String> ls(String path) {
            rwLock.readLock().lock();
            try {
                FileSystemNode node = resolveNode(parsePath(path));
                if (!node.isDirectory()) {
                    return List.of(node.getName());
                }
                return ((DirectoryNode) node).listNames();
            } finally {
                rwLock.readLock().unlock();
            }
        }

        public void rm(String path, boolean recursive) {
            List<String> parts = parsePath(path);
            if (parts.isEmpty()) {
                throw new FileSystemException("Cannot delete root directory");
            }
            rwLock.writeLock().lock();
            try {
                DirectoryNode parent = resolveParentDirectory(parts, false);
                String targetName = parts.get(parts.size() - 1);
                FileSystemNode target = parent.getChild(targetName);
                if (target == null) {
                    throw new PathNotFoundException("Path not found: " + path);
                }
                if (target.isDirectory() && !((DirectoryNode) target).isEmpty() && !recursive) {
                    throw new DirectoryNotEmptyException("Directory not empty: " + path);
                }
                parent.removeChild(targetName);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public void mv(String srcPath, String destPath) {
            List<String> srcParts = parsePath(srcPath);
            List<String> destParts = parsePath(destPath);
            if (srcParts.isEmpty()) {
                throw new FileSystemException("Cannot move root directory");
            }
            if (destParts.isEmpty()) {
                throw new FileSystemException("Cannot overwrite root directory");
            }

            rwLock.writeLock().lock();
            try {
                DirectoryNode srcParent = resolveParentDirectory(srcParts, false);
                String srcName = srcParts.get(srcParts.size() - 1);
                FileSystemNode srcNode = srcParent.getChild(srcName);
                if (srcNode == null) {
                    throw new PathNotFoundException("Source not found: " + srcPath);
                }

                // Check if dest exists and is a directory -> move into dest directory
                FileSystemNode maybeDest = tryResolveNode(destParts);
                DirectoryNode targetParent;
                String newName;
                if (maybeDest != null && maybeDest.isDirectory()) {
                    targetParent = (DirectoryNode) maybeDest;
                    newName = srcName;
                    if (targetParent.getChild(newName) != null) {
                        throw new PathAlreadyExistsException("Target already exists inside destination");
                    }
                } else if (maybeDest != null) {
                    throw new PathAlreadyExistsException("Destination file already exists: " + destPath);
                } else {
                    targetParent = resolveParentDirectory(destParts, false);
                    newName = destParts.get(destParts.size() - 1);
                }

                // Guard against moving a directory into its own subtree
                if (srcNode.isDirectory() && isAncestor((DirectoryNode) srcNode, targetParent)) {
                    throw new FileSystemException("Cannot move a directory into its own subtree");
                }

                srcParent.removeChild(srcName);
                srcNode.name = newName;
                targetParent.putChild(srcNode);
            } finally {
                rwLock.writeLock().unlock();
            }
        }

        public long du(String path) {
            rwLock.readLock().lock();
            try {
                return resolveNode(parsePath(path)).getSize();
            } finally {
                rwLock.readLock().unlock();
            }
        }

        public List<String> find(String startPath, NodeFilter filter) {
            Objects.requireNonNull(filter, "filter");
            List<String> parts = parsePath(startPath);
            rwLock.readLock().lock();
            try {
                FileSystemNode start = resolveNode(parts);
                String normalizedBase = parts.isEmpty() ? "" : "/" + String.join("/", parts);
                List<String> results = new ArrayList<>();
                dfsFind(normalizedBase.isEmpty() ? "/" : normalizedBase, start, filter, results);
                return results;
            } finally {
                rwLock.readLock().unlock();
            }
        }

        private void dfsFind(String currentPath, FileSystemNode node, NodeFilter filter, List<String> results) {
            if (filter.matches(currentPath, node)) {
                results.add(currentPath);
            }
            if (node.isDirectory()) {
                DirectoryNode dir = (DirectoryNode) node;
                for (Map.Entry<String, FileSystemNode> entry : dir.getChildrenView().entrySet()) {
                    String childPath = currentPath.equals("/")
                            ? "/" + entry.getKey()
                            : currentPath + "/" + entry.getKey();
                    dfsFind(childPath, entry.getValue(), filter, results);
                }
            }
        }

        private boolean isAncestor(DirectoryNode possibleAncestor, DirectoryNode node) {
            DirectoryNode curr = node;
            while (curr != null) {
                if (curr == possibleAncestor) {
                    return true;
                }
                curr = curr.getParent();
            }
            return false;
        }

        private DirectoryNode resolveParentDirectory(List<String> parts, boolean createParents) {
            DirectoryNode curr = root;
            for (int i = 0; i < parts.size() - 1; i++) {
                String seg = parts.get(i);
                FileSystemNode child = curr.getChild(seg);
                if (child == null) {
                    if (!createParents) {
                        throw new PathNotFoundException("Directory not found: " + seg);
                    }
                    DirectoryNode created = new DirectoryNode(seg, curr);
                    curr.putChild(created);
                    curr = created;
                } else if (!child.isDirectory()) {
                    throw new FileSystemException("Not a directory: " + seg);
                } else {
                    curr = (DirectoryNode) child;
                }
            }
            return curr;
        }

        private FileSystemNode resolveNode(List<String> parts) {
            FileSystemNode node = tryResolveNode(parts);
            if (node == null) {
                throw new PathNotFoundException("Path not found: /" + String.join("/", parts));
            }
            return node;
        }

        private FileSystemNode tryResolveNode(List<String> parts) {
            FileSystemNode curr = root;
            for (String seg : parts) {
                if (!curr.isDirectory()) {
                    return null;
                }
                curr = ((DirectoryNode) curr).getChild(seg);
                if (curr == null) {
                    return null;
                }
            }
            return curr;
        }

        private List<String> parsePath(String path) {
            if (path == null || !path.startsWith("/")) {
                throw new IllegalArgumentException("Path must start with '/': " + path);
            }
            List<String> stack = new ArrayList<>();
            for (String token : path.split("/")) {
                if (token.isEmpty() || token.equals(".")) {
                    continue;
                }
                if (token.equals("..")) {
                    if (!stack.isEmpty()) {
                        stack.remove(stack.size() - 1);
                    }
                } else {
                    stack.add(token);
                }
            }
            return stack;
        }
    }

    // ========================== Self-Test Suite ==========================

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError("FAILED: " + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        FileSystemService fs = new FileSystemService();

        // 1. mkdir, writeFile, append, readFile, ls sorted order
        fs.mkdir("/app/src/main", true);
        fs.writeFile("/app/src/main/App.java", "class App {}", false);
        fs.writeFile("/app/src/main/App.java", "\n// v2", true);
        fs.writeFile("/app/README.md", "# Docs", false);

        check("class App {}\n// v2".equals(fs.readFile("/app/src/main/App.java")), "Append should preserve prior content");
        check(fs.ls("/app").equals(List.of("README.md", "src")), "ls must return sorted entries");
        check(fs.ls("/app/README.md").equals(List.of("README.md")), "ls on a file returns file name");

        // 2. Composite du() size calculation
        long expectedBytes = "class App {}\n// v2".getBytes(StandardCharsets.UTF_8).length
                + "# Docs".getBytes(StandardCharsets.UTF_8).length;
        check(fs.du("/app") == expectedBytes, "Composite directory size must match sum of files");

        // 3. Specification find() with combinators
        List<String> javaFiles = fs.find("/", NodeFilter.byExtension("java").and(NodeFilter.minSize(5)));
        check(javaFiles.equals(List.of("/app/src/main/App.java")), "Find should match .java >= 5 bytes");

        // 4. mv & cycle guard
        fs.mkdir("/app/archive", false);
        fs.mv("/app/README.md", "/app/archive");
        check(fs.ls("/app/archive").equals(List.of("README.md")), "mv into directory should relocate file");

        boolean cycleRejected = false;
        try {
            fs.mv("/app/src", "/app/src/main/nested");
        } catch (FileSystemException e) {
            cycleRejected = true;
        }
        check(cycleRejected, "Moving directory into its own subtree must fail");

        // 5. rm non-empty without recursive fails, with recursive succeeds
        boolean nonEmptyFail = false;
        try {
            fs.rm("/app/src", false);
        } catch (DirectoryNotEmptyException e) {
            nonEmptyFail = true;
        }
        check(nonEmptyFail, "Non-recursive rm on non-empty dir must throw DirectoryNotEmptyException");
        fs.rm("/app/src", true);
        check(fs.ls("/app").equals(List.of("archive")), "Recursive rm should remove subtree");

        // 6. Multi-threaded concurrent read/write stress test
        int writers = 4;
        int readers = 4;
        int opsPerThread = 50;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(writers + readers);
        AtomicInteger errors = new AtomicInteger(0);
        ExecutorService pool = Executors.newFixedThreadPool(writers + readers);

        for (int w = 0; w < writers; w++) {
            final int id = w;
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        fs.writeFile("/concurrent/w" + id + "/f" + i + ".txt", "payload-" + i, false);
                    }
                } catch (Throwable t) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        for (int r = 0; r < readers; r++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        fs.find("/", NodeFilter.byExtension(".txt"));
                        fs.du("/");
                    }
                } catch (Throwable t) {
                    errors.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        check(done.await(5, TimeUnit.SECONDS), "Concurrent FS workload should complete");
        pool.shutdown();
        check(errors.get() == 0, "Zero concurrency errors expected, got " + errors.get());
        check(fs.find("/concurrent", NodeFilter.filesOnly()).size() == writers * opsPerThread,
                "All concurrently written files must be present");

        System.out.println("ALL InMemoryFileSystem TESTS PASSED!");
    }
}
