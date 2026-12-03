package in.systemdecoded.lld.filesystem;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

enum FsErrorCode { ENOENT, ENOTDIR, EISDIR, EEXIST, EINVAL, ENOSPC, EPERM }

final class FsException extends RuntimeException {
    final FsErrorCode code;

    FsException(FsErrorCode code, String msg) {
        super(code + ": " + msg);
        this.code = code;
    }

    FsErrorCode code() {
        return code;
    }
}

record NodeMeta(String name, DirectoryNode parent) {}

sealed interface FsNode permits FileNode, DirectoryNode {
    long inodeId();
    String name();
    DirectoryNode parent();
    boolean isDirectory();
    long sizeBytes();
    boolean isDeleted();
}

final class FileNode implements FsNode {
    private final long inodeId;
    private volatile NodeMeta meta;
    private volatile boolean deleted = false;

    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private ByteArrayOutputStream buffer = new ByteArrayOutputStream();

    FileNode(long inodeId, String name, DirectoryNode parent) {
        this.inodeId = inodeId;
        this.meta = new NodeMeta(Objects.requireNonNull(name), Objects.requireNonNull(parent));
    }

    @Override public long inodeId() { return inodeId; }
    @Override public String name() { return meta.name(); }
    @Override public DirectoryNode parent() { return meta.parent(); }
    @Override public boolean isDirectory() { return false; }
    @Override public boolean isDeleted() { return deleted; }

    void relocate(String newName, DirectoryNode newParent) {
        this.meta = new NodeMeta(Objects.requireNonNull(newName), Objects.requireNonNull(newParent));
    }

    long markDeletedAndGetFreedBytes() {
        rwLock.writeLock().lock();
        try {
            if (deleted) return 0L;
            deleted = true;
            long freed = buffer.size();
            buffer = new ByteArrayOutputStream(0);
            return freed;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    @Override
    public long sizeBytes() {
        rwLock.readLock().lock();
        try {
            return deleted ? 0L : buffer.size();
        } finally {
            rwLock.readLock().unlock();
        }
    }

    String readUtf8() {
        rwLock.readLock().lock();
        try {
            if (deleted) throw new FsException(FsErrorCode.ENOENT, "File was deleted: " + meta.name());
            return buffer.toString(StandardCharsets.UTF_8);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    long writeUtf8(String text, boolean append, AtomicLong totalBytes, long maxTotalBytes) {
        if (text == null) {
            throw new FsException(FsErrorCode.EINVAL, "File content cannot be null");
        }
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        rwLock.writeLock().lock();
        try {
            if (deleted) throw new FsException(FsErrorCode.ENOENT, "File was deleted: " + meta.name());
            long oldSize = buffer.size();
            long newSize = append ? oldSize + bytes.length : (long) bytes.length;
            long delta = newSize - oldSize;

            if (delta > 0 && !tryReserveQuota(totalBytes, maxTotalBytes, delta)) {
                throw new FsException(FsErrorCode.ENOSPC, "Filesystem byte quota exceeded");
            }
            if (!append) {
                buffer = new ByteArrayOutputStream(bytes.length);
            }
            buffer.writeBytes(bytes);
            if (delta < 0) {
                totalBytes.addAndGet(delta);
            }
            return delta;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    private static boolean tryReserveQuota(AtomicLong used, long max, long delta) {
        while (true) {
            long cur = used.get();
            if (delta > max - cur) return false;
            if (used.compareAndSet(cur, cur + delta)) return true;
        }
    }
}

final class DirectoryNode implements FsNode {
    private final long inodeId;
    private volatile NodeMeta meta; // parent is null only for root
    private volatile boolean deleted = false;

    final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    final Map<String, FsNode> children = new TreeMap<>();

    DirectoryNode(long inodeId, String name, DirectoryNode parent) {
        this.inodeId = inodeId;
        this.meta = new NodeMeta(Objects.requireNonNull(name), parent);
    }

    @Override public long inodeId() { return inodeId; }
    @Override public String name() { return meta.name(); }
    @Override public DirectoryNode parent() {
        DirectoryNode p = meta.parent();
        return p == null ? this : p;
    }
    @Override public boolean isDirectory() { return true; }
    @Override public boolean isDeleted() { return deleted; }

    void relocate(String newName, DirectoryNode newParent) {
        this.meta = new NodeMeta(Objects.requireNonNull(newName), Objects.requireNonNull(newParent));
    }

    void requireNotDeleted() {
        if (deleted) {
            throw new FsException(FsErrorCode.ENOENT, "Directory was removed: " + meta.name());
        }
    }

    List<FsNode> snapshotChildren() {
        rwLock.readLock().lock();
        try {
            if (deleted) return List.of();
            return new ArrayList<>(children.values());
        } finally {
            rwLock.readLock().unlock();
        }
    }

    @Override
    public long sizeBytes() {
        long total = 0L;
        for (FsNode child : snapshotChildren()) {
            total += child.sizeBytes();
        }
        return total;
    }

    List<String> listNames() {
        rwLock.readLock().lock();
        try {
            requireNotDeleted();
            return Collections.unmodifiableList(new ArrayList<>(children.keySet()));
        } finally {
            rwLock.readLock().unlock();
        }
    }

    FsNode getChild(String childName) {
        rwLock.readLock().lock();
        try {
            requireNotDeleted();
            return children.get(childName);
        } finally {
            rwLock.readLock().unlock();
        }
    }

    DirectoryNode getOrCreateSubdir(String dirName, AtomicLong inodeSeq) {
        rwLock.writeLock().lock();
        try {
            requireNotDeleted();
            FsNode existing = children.get(dirName);
            if (existing == null) {
                DirectoryNode dir = new DirectoryNode(inodeSeq.incrementAndGet(), dirName, this);
                children.put(dirName, dir);
                return dir;
            }
            if (!(existing instanceof DirectoryNode dir)) {
                throw new FsException(FsErrorCode.ENOTDIR, "Component is a file: " + dirName);
            }
            return dir;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    FileNode getOrCreateFile(String fileName, AtomicLong inodeSeq) {
        rwLock.writeLock().lock();
        try {
            requireNotDeleted();
            FsNode existing = children.get(fileName);
            if (existing == null) {
                FileNode file = new FileNode(inodeSeq.incrementAndGet(), fileName, this);
                children.put(fileName, file);
                return file;
            }
            if (!(existing instanceof FileNode file)) {
                throw new FsException(FsErrorCode.EISDIR, "Component is a directory: " + fileName);
            }
            return file;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    void tryMarkDeletedIfEmpty() {
        rwLock.writeLock().lock();
        try {
            requireNotDeleted();
            if (!children.isEmpty()) {
                throw new FsException(FsErrorCode.EEXIST, "Destination directory is not empty: " + meta.name());
            }
            deleted = true;
        } finally {
            rwLock.writeLock().unlock();
        }
    }

    long markSubtreeDeleted() {
        List<FsNode> kids;
        rwLock.writeLock().lock();
        try {
            if (deleted) return 0L;
            deleted = true;
            kids = new ArrayList<>(children.values());
            children.clear();
        } finally {
            rwLock.writeLock().unlock();
        }
        long freed = 0L;
        for (FsNode child : kids) {
            if (child instanceof FileNode f) freed += f.markDeletedAndGetFreedBytes();
            else if (child instanceof DirectoryNode d) freed += d.markSubtreeDeleted();
        }
        return freed;
    }
}

final class InMemoryFileSystem {
    private final AtomicLong inodeSeq = new AtomicLong(0);
    private final DirectoryNode root = new DirectoryNode(inodeSeq.incrementAndGet(), "/", null);
    private final AtomicLong totalBytes = new AtomicLong(0);
    private final long maxTotalBytes;

    // VFS-style rename mutex: prevents two concurrent mv() calls from creating cycles.
    private final ReentrantLock dirRenameLock = new ReentrantLock();

    InMemoryFileSystem(long maxTotalBytes) {
        if (maxTotalBytes <= 0) throw new IllegalArgumentException("maxTotalBytes must be > 0");
        this.maxTotalBytes = maxTotalBytes;
    }

    List<String> ls(String path) {
        FsNode node = resolve(path);
        if (node == null) throw new FsException(FsErrorCode.ENOENT, "Path does not exist: " + path);
        if (node instanceof FileNode file) {
            if (file.isDeleted()) throw new FsException(FsErrorCode.ENOENT, "Path does not exist: " + path);
            return List.of(file.name());
        }
        return ((DirectoryNode) node).listNames();
    }

    void mkdir(String path) {
        DirectoryNode curr = root;
        for (String seg : parseNormalizedSegments(path)) {
            curr = curr.getOrCreateSubdir(seg, inodeSeq);
        }
    }

    void writeFile(String path, String content, boolean append) {
        rejectDirectorySuffixOnFileOp(path);
        if (content == null) throw new FsException(FsErrorCode.EINVAL, "File content cannot be null");
        List<String> segs = parseNormalizedSegments(path);
        if (segs.isEmpty()) throw new FsException(FsErrorCode.EISDIR, "Cannot write to root");

        DirectoryNode curr = root;
        for (int i = 0; i < segs.size() - 1; i++) {
            curr = curr.getOrCreateSubdir(segs.get(i), inodeSeq);
        }
        FileNode file = curr.getOrCreateFile(segs.getLast(), inodeSeq);
        file.writeUtf8(content, append, totalBytes, maxTotalBytes);
    }

    String readFile(String path) {
        rejectDirectorySuffixOnFileOp(path);
        FsNode node = resolve(path);
        if (node == null) throw new FsException(FsErrorCode.ENOENT, "Path does not exist: " + path);
        if (!(node instanceof FileNode file)) throw new FsException(FsErrorCode.EISDIR, "Not a file: " + path);
        return file.readUtf8();
    }

    long du(String path) {
        FsNode node = resolve(path);
        if (node == null) throw new FsException(FsErrorCode.ENOENT, "Path does not exist: " + path);
        return node.sizeBytes();
    }

    long totalUsedBytes() {
        return totalBytes.get();
    }

    boolean rm(String path) {
        List<String> segs = parseNormalizedSegments(path);
        if (segs.isEmpty()) throw new FsException(FsErrorCode.EPERM, "Cannot remove root");

        DirectoryNode parent = resolveParent(segs);
        if (parent == null) return false;

        FsNode removed;
        parent.rwLock.writeLock().lock();
        try {
            parent.requireNotDeleted();
            removed = parent.children.remove(segs.getLast());
        } finally {
            parent.rwLock.writeLock().unlock();
        }
        if (removed == null) return false;

        long freed = (removed instanceof FileNode f)
                ? f.markDeletedAndGetFreedBytes()
                : ((DirectoryNode) removed).markSubtreeDeleted();
        totalBytes.addAndGet(-freed);
        return true;
    }

    void mv(String srcPath, String dstPath) {
        List<String> srcSegs = parseNormalizedSegments(srcPath);
        List<String> dstSegs = parseNormalizedSegments(dstPath);
        if (srcSegs.isEmpty() || dstSegs.isEmpty()) {
            throw new FsException(FsErrorCode.EINVAL, "Cannot move root directory");
        }
        if (srcSegs.equals(dstSegs)) return;

        dirRenameLock.lock();
        try {
            DirectoryNode srcParent = resolveParent(srcSegs);
            DirectoryNode dstParent = resolveParent(dstSegs);
            if (srcParent == null || dstParent == null) {
                throw new FsException(FsErrorCode.ENOENT, "Source or destination parent missing");
            }

            lockParentsByInode(srcParent, dstParent, () -> {
                srcParent.requireNotDeleted();
                dstParent.requireNotDeleted();

                String srcName = srcSegs.getLast();
                String dstName = dstSegs.getLast();
                FsNode srcNode = srcParent.children.get(srcName);
                if (srcNode == null) {
                    throw new FsException(FsErrorCode.ENOENT, "Source not found: " + srcPath);
                }
                if (srcNode instanceof DirectoryNode srcDir && isAncestor(srcDir, dstParent)) {
                    throw new FsException(FsErrorCode.EINVAL, "Cannot move directory into its own subtree");
                }

                FsNode existingDst = dstParent.children.get(dstName);
                if (existingDst != null) {
                    if (existingDst.isDirectory() != srcNode.isDirectory()) {
                        throw new FsException(FsErrorCode.EEXIST, "Cannot overwrite file/dir with mismatched type");
                    }
                    if (existingDst instanceof DirectoryNode existingDir) {
                        existingDir.tryMarkDeletedIfEmpty();
                    }
                }

                srcParent.children.remove(srcName);
                if (existingDst instanceof FileNode oldFile) {
                    totalBytes.addAndGet(-oldFile.markDeletedAndGetFreedBytes());
                }

                if (srcNode instanceof FileNode f) f.relocate(dstName, dstParent);
                else ((DirectoryNode) srcNode).relocate(dstName, dstParent);
                dstParent.children.put(dstName, srcNode);
            });
        } finally {
            dirRenameLock.unlock();
        }
    }

    private static void rejectDirectorySuffixOnFileOp(String path) {
        if (path != null && path.length() > 1 && (path.endsWith("/") || path.endsWith("/."))) {
            throw new FsException(FsErrorCode.EISDIR, "File path cannot end with '/' or '/.': " + path);
        }
    }

    private static void lockParentsByInode(DirectoryNode a, DirectoryNode b, Runnable action) {
        if (a == b) {
            a.rwLock.writeLock().lock();
            try { action.run(); } finally { a.rwLock.writeLock().unlock(); }
            return;
        }
        DirectoryNode first = a.inodeId() < b.inodeId() ? a : b;
        DirectoryNode second = (first == a) ? b : a;
        first.rwLock.writeLock().lock();
        try {
            second.rwLock.writeLock().lock();
            try { action.run(); } finally { second.rwLock.writeLock().unlock(); }
        } finally {
            first.rwLock.writeLock().unlock();
        }
    }

    private static boolean isAncestor(DirectoryNode candidate, DirectoryNode node) {
        DirectoryNode curr = node;
        while (curr != null) {
            if (curr.isDeleted()) {
                throw new FsException(FsErrorCode.ENOENT, "Ancestor directory was removed");
            }
            if (curr == candidate) return true;
            DirectoryNode p = curr.parent();
            if (p == curr) break;
            curr = p;
        }
        return false;
    }

    private DirectoryNode resolveParent(List<String> segs) {
        DirectoryNode curr = root;
        for (int i = 0; i < segs.size() - 1; i++) {
            FsNode next = curr.getChild(segs.get(i));
            if (!(next instanceof DirectoryNode dir)) return null;
            curr = dir;
        }
        return curr;
    }

    FsNode resolve(String path) {
        FsNode curr = root;
        for (String seg : parseNormalizedSegments(path)) {
            if (!(curr instanceof DirectoryNode dir)) return null;
            curr = dir.getChild(seg);
            if (curr == null) return null;
        }
        return curr;
    }

    static List<String> parseNormalizedSegments(String path) {
        if (path == null || !path.startsWith("/") || path.indexOf('\0') >= 0) {
            throw new FsException(FsErrorCode.EINVAL, "Invalid absolute path: " + path);
        }
        List<String> stack = new ArrayList<>();
        for (String raw : path.split("/")) {
            if (raw.isEmpty() || ".".equals(raw)) continue;
            if ("..".equals(raw)) {
                if (!stack.isEmpty()) stack.removeLast();
            } else {
                stack.add(raw);
            }
        }
        return Collections.unmodifiableList(stack);
    }
}
