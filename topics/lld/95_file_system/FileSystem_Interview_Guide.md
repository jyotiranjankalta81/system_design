# 95. Design an In-Memory File System — Complete LLD Interview Guide

> **Priority:** P2 | **Key Concepts:** Composite Pattern (`FileSystemNode`, `FileNode`, `DirectoryNode`), Path Resolution (`mkdir -p`, `ls`, `rm -r`, `mv`), Specification/Strategy Search (`find`), `ReentrantReadWriteLock` Concurrency  
> **Code:** [InMemoryFileSystem.java](file:///Users/jyotiranjankalta/Projects/SystemDesign/system_design_principle/lld/95_file_system/InMemoryFileSystem.java)

---

## 1. Interview Clarifying Questions & Requirements

### Questions to Ask in the First 5 Minutes
1. **Core Operations:** Which POSIX-like operations are expected? *(`mkdir -p`, `touch` / `writeFile` / `appendFile`, `readFile`, `ls` sorted lexicographically, `rm` / `rm -r`, `mv`, recursive `getSize()`, and `find` search.)*
2. **File vs Directory Semantics:** What happens if `ls` is called on a file path vs a directory path? *(If file -> returns `[fileName]`; if directory -> returns sorted list of direct child names.)*
3. **Path Edge Cases:** How should paths like `"/"`, `"/a/b/"`, `"/a//b"`, or `".."` / `"."` be handled? *(Normalize paths cleanly; reject invalid/missing parent paths unless `-p` is specified.)*
4. **Search Extensibility:** How might search requirements grow? *(Support composable `NodeFilter` / Specification predicates: by name regex, extension, min/max size, or node type.)*
5. **Thread Safety:** Must concurrent reads (`ls`, `readFile`, `find`) run in parallel while structural mutations (`mkdir`, `rm`, `mv`, `writeFile`) are serialized? *(Yes—`ReentrantReadWriteLock`.)*

---

## 2. Core Entities & Class Diagram

```mermaid
classDiagram
    class FileSystemNode {
        <<abstract>>
        #String name
        #DirectoryNode parent
        #Instant createdAt
        #Instant updatedAt
        +isDirectory() boolean*
        +getSize() long*
    }

    class FileNode {
        -StringBuilder content
        +write(String, boolean append)
        +read() String
        +getSize() long
        +isDirectory() boolean
    }

    class DirectoryNode {
        -TreeMap~String, FileSystemNode~ children
        +getChild(String) FileSystemNode
        +addChild(FileSystemNode)
        +removeChild(String) FileSystemNode
        +listNames() List~String~
        +getSize() long
        +isDirectory() boolean
    }

    class NodeFilter {
        <<interface>>
        +matches(String path, FileSystemNode node) boolean
        +and(NodeFilter other) NodeFilter
    }

    class FileSystemService {
        -DirectoryNode root
        -ReentrantReadWriteLock rwLock
        +mkdir(String path, boolean recursive)
        +writeFile(String path, String data, boolean append)
        +readFile(String path) String
        +ls(String path) List~String~
        +rm(String path, boolean recursive)
        +mv(String srcPath, String destPath)
        +find(String startPath, NodeFilter filter) List~String~
        +du(String path) long
    }

    FileSystemNode <|-- FileNode
    FileSystemNode <|-- DirectoryNode
    DirectoryNode "1" o-- "*" FileSystemNode : children
    FileSystemService *-- DirectoryNode : root
    FileSystemService ..> NodeFilter : uses
```

---

## 3. SOLID Principles & Design Patterns Applied

1. **Composite Pattern (`FileSystemNode`, `FileNode`, `DirectoryNode`):**
   - Treats individual files and nested directories uniformly! Calling `node.getSize()` on a `FileNode` returns its byte length, while calling `node.getSize()` on a `DirectoryNode` recursively sums its children's sizes.
2. **Specification Pattern (`NodeFilter`):**
   - Decouples `find()` traversal from filtering criteria (`byExtension(".java")`, `minSize(100)`, `filesOnly()`), supporting `.and()`, `.or()`, `.not()` composition without changing `FileSystemService`.
3. **SRP & Encapsulation:**
   - `PathResolver` / path normalization logic is isolated from node storage (`TreeMap` maintains sorted directory listings in $O(\log K)$ without sorting on every `ls()` call).

---

## 4. Thread Safety & Edge Cases

- **`ReentrantReadWriteLock`:**
  - `ls`, `readFile`, `du`, and `find` acquire `rwLock.readLock()` — multiple readers run concurrently without blocking one another.
  - `mkdir`, `writeFile`, `rm`, and `mv` acquire `rwLock.writeLock()` — prevents reading half-moved subtrees or dangling parent pointers.
- **Cycle Prevention on `mv`:** Moving `/a` into `/a/b` must be explicitly rejected (`IllegalArgumentException`) before mutating parent/child pointers, otherwise it creates an infinite tree cycle and `StackOverflowError` on `du()`.
- **Root Protection:** Deleting or moving `"/"` is rejected; `rm` on a non-empty directory without `recursive=true` throws `DirectoryNotEmptyException`.

---

## 5. Complexity & Interview Rapid-Fire Q&A

| Operation | Complexity | Notes |
| :--- | :--- | :--- |
| Path traversal (depth $D$, children $K$) | $O(D \log K)$ | `TreeMap` lookup per segment |
| `ls(dir)` ($M$ children) | $O(M)$ | Already sorted in `TreeMap`! |
| `find(root, filter)` ($N$ nodes) | $O(N)$ | DFS traversal |

**Q1: Why `TreeMap` instead of `HashMap` inside `DirectoryNode`?**  
*A:* `ls` requires lexicographically sorted output. `TreeMap` maintains sorted order at insertion time, avoiding $O(M \log M)$ sorting on every `ls()` call.

**Q2: How would you optimize `du()` (directory size) for millions of files?**  
*A:* Maintain a cached `cachedSize` field on each `DirectoryNode` and propagate `delta` upward to ancestors on `writeFile`/`rm` (classic materialized aggregate).

**Q3: How would you scale locking beyond a single `rwLock`?**  
*A:* Use **hierarchical intent/path locking** (lock ancestor directories in shared/intent mode and the target subtree root in exclusive mode, always in top-down order to prevent deadlocks).

---

## 6. How to Compile & Run

```bash
javac -d /tmp/lld_95 lld/95_file_system/InMemoryFileSystem.java
java -cp /tmp/lld_95 InMemoryFileSystem
```
