package com.syncbridge.nativeapp.pipeline

import android.Manifest
import android.content.ContentResolver
import android.content.Context
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.DocumentsContract
import androidx.core.content.ContextCompat
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.ManifestEntry
import com.syncbridge.nativeapp.protocol.StorageIoMode
import org.json.JSONObject
import java.io.File
import java.io.FileInputStream
import java.io.RandomAccessFile
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.security.MessageDigest
import java.util.LinkedHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Dual-Engine High-Speed Android Storage Engine:
 * 1. DIRECT_POSIX (fastest): When MANAGE_EXTERNAL_STORAGE (or API 29 legacy storage permission) is
 *    granted and the selected SAF tree maps to /storage/emulated/0/... or /storage/<uuid>/...,
 *    bypasses SAF Binder IPC completely for multi-threaded POSIX File scanning, direct FileChannel
 *    RandomAccessFile I/O, and exact lastModified timestamp preservation.
 * 2. SAF_BINDER (universal fallback): Uses DocumentsContract.buildChildDocumentsUriUsingTree +
 *    ContentResolver.query() + LRU documentId caches + ParcelFileDescriptor.fileDescriptor FileChannel
 *    with Direct ByteBuffers (avoiding DocumentFile wrappers).
 */
class StorageSafEngine(
    private val appContext: Context,
    private val treeUri: Uri
) {
    companion object {
        private const val DIR_MIME = DocumentsContract.Document.MIME_TYPE_DIR
        private const val MANIFEST_NAME = ".syncbridge-manifest.json"
        private const val MAX_DIR_CACHE_ENTRIES = 8192
        private const val MAX_FILE_CACHE_ENTRIES = 32768

        private val SCAN_PROJECTION = arrayOf(
            DocumentsContract.Document.COLUMN_DOCUMENT_ID,
            DocumentsContract.Document.COLUMN_DISPLAY_NAME,
            DocumentsContract.Document.COLUMN_MIME_TYPE,
            DocumentsContract.Document.COLUMN_SIZE,
            DocumentsContract.Document.COLUMN_LAST_MODIFIED
        )

        private val HEX_CHARS = "0123456789abcdef".toCharArray()

        fun bytesToHex(bytes: ByteArray): String {
            val out = CharArray(bytes.size * 2)
            for (i in bytes.indices) {
                val v = bytes[i].toInt() and 0xFF
                out[i * 2] = HEX_CHARS[v ushr 4]
                out[i * 2 + 1] = HEX_CHARS[v and 0x0F]
            }
            return String(out)
        }

        fun hasAllFilesAccess(context: Context): Boolean {
            return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                Environment.isExternalStorageManager()
            } else {
                ContextCompat.checkSelfPermission(
                    context,
                    Manifest.permission.WRITE_EXTERNAL_STORAGE
                ) == PackageManager.PERMISSION_GRANTED
            }
        }
    }

    private val contentResolver: ContentResolver = appContext.contentResolver
    private val rootDocId: String = try {
        DocumentsContract.getTreeDocumentId(treeUri)
    } catch (_: Throwable) {
        treeUri.lastPathSegment ?: ""
    }
    private val directRootDir: File? = resolveDirectRootDir()
    private val dirCreateLock = Any()
    private val dirCacheLock = Any()
    private val fileCacheLock = Any()

    val ioMode: StorageIoMode =
        if (directRootDir != null) StorageIoMode.DIRECT_POSIX else StorageIoMode.SAF_BINDER

    private val dirIdCache = object : LinkedHashMap<String, String>(512, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
            return size > MAX_DIR_CACHE_ENTRIES
        }
    }

    private val fileIdCache = object : LinkedHashMap<String, String>(4096, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
            return size > MAX_FILE_CACHE_ENTRIES
        }
    }

    // Tracks directories whose full child listing has already been loaded into fileIdCache/dirIdCache,
    // avoiding O(N) Binder cursor scans (findChildDocId) when creating brand-new files.
    private val scannedParentDirs = HashSet<String>()

    init {
        synchronized(dirCacheLock) {
            dirIdCache[""] = rootDocId
        }
    }

    private fun getCachedDirId(key: String): String? = synchronized(dirCacheLock) { dirIdCache[key] }
    private fun putCachedDirId(key: String, id: String) = synchronized(dirCacheLock) { dirIdCache[key] = id }
    private fun getCachedFileId(key: String): String? = synchronized(fileCacheLock) { fileIdCache[key] }
    private fun putCachedFileId(key: String, id: String) = synchronized(fileCacheLock) { fileIdCache[key] = id }
    private fun removeCachedFileId(key: String) = synchronized(fileCacheLock) { fileIdCache.remove(key) }
    private fun markParentDirScanned(parentKey: String) = synchronized(fileCacheLock) {
        if (fileIdCache.size < MAX_FILE_CACHE_ENTRIES - 128) {
            scannedParentDirs.add(parentKey)
        }
    }
    private fun isParentDirScanned(parentKey: String): Boolean = synchronized(fileCacheLock) {
        scannedParentDirs.contains(parentKey)
    }

    fun isExternalRemovableStorage(): Boolean {
        if (rootDocId.isEmpty()) return false
        val colon = rootDocId.indexOf(':')
        if (colon < 0) return false
        val volume = rootDocId.substring(0, colon)
        return volume.isNotEmpty() && !volume.equals("primary", ignoreCase = true)
    }

    fun matchesTreeAndMode(uri: Uri, expectedAllFilesAccess: Boolean): Boolean {
        if (treeUri != uri) return false
        val expectedDirect = expectedAllFilesAccess && directRootDir != null
        val currentlyDirect = ioMode == StorageIoMode.DIRECT_POSIX
        return if (expectedAllFilesAccess) {
            currentlyDirect || resolveDirectRootDir() == null
        } else {
            !currentlyDirect
        }
    }

    fun clearCaches() {
        synchronized(dirCacheLock) {
            dirIdCache.clear()
            dirIdCache[""] = rootDocId
        }
        synchronized(fileCacheLock) {
            fileIdCache.clear()
            scannedParentDirs.clear()
        }
    }

    @Suppress("DEPRECATION")
    private fun resolveDirectRootDir(): File? {
        if (!hasAllFilesAccess(appContext)) return null
        if (rootDocId.isEmpty()) return null
        val authority = treeUri.authority ?: return null
        if (authority != "com.android.externalstorage.documents") return null
        val colon = rootDocId.indexOf(':')
        if (colon < 0) return null
        val volume = rootDocId.substring(0, colon)
        val subPath = rootDocId.substring(colon + 1).trimStart('/')

        val baseDir: File = if (volume.equals("primary", ignoreCase = true)) {
            Environment.getExternalStorageDirectory()
        } else {
            File("/storage", volume)
        }
        val candidate = if (subPath.isEmpty()) baseDir else File(baseDir, subPath)
        return try {
            if (candidate.exists() && candidate.isDirectory && candidate.canRead()) {
                candidate
            } else {
                null
            }
        } catch (_: Throwable) {
            null
        }
    }

    private fun resolveDirectChildFile(relativePath: String): File? {
        val root = directRootDir ?: return null
        val parts = relativePath.split('/').filter { it.isNotEmpty() && it != "." && it != ".." }
        if (parts.isEmpty()) return null
        var cur = root
        for (p in parts) {
            cur = File(cur, p)
        }
        return cur
    }

    @Suppress("DEPRECATION")
    private fun resolvePhysicalFileBestEffort(relativePath: String): File? {
        resolveDirectChildFile(relativePath)?.let { return it }
        if (rootDocId.isEmpty()) return null
        if (treeUri.authority != "com.android.externalstorage.documents") return null
        val colon = rootDocId.indexOf(':')
        if (colon < 0) return null
        val volume = rootDocId.substring(0, colon)
        val subPath = rootDocId.substring(colon + 1).trimStart('/')
        val baseDir: File = if (volume.equals("primary", ignoreCase = true)) {
            Environment.getExternalStorageDirectory()
        } else {
            File("/storage", volume)
        }
        var cur = if (subPath.isEmpty()) baseDir else File(baseDir, subPath)
        val parts = relativePath.split('/').filter { it.isNotEmpty() && it != "." && it != ".." }
        if (parts.isEmpty()) return null
        for (p in parts) {
            cur = File(cur, p)
        }
        return cur
    }

    fun extractMediaCaptureTimeMs(relativePath: String): Long? {
        if (!MediaTimestampExtractor.isMediaFile(relativePath)) return null
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists() && directTarget.isFile) {
            return MediaTimestampExtractor.extractFromFile(relativePath, directTarget)
        }
        val docId = resolveExistingFileDocId(relativePath) ?: return null
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
        return try {
            contentResolver.openFileDescriptor(docUri, "r")?.use { pfd ->
                MediaTimestampExtractor.extractFromPfd(relativePath, pfd)
            }
        } catch (_: Throwable) {
            null
        }
    }

    fun getRootFolderName(): String {
        directRootDir?.let { dir ->
            val n = try { dir.name } catch (_: Throwable) { null }
            if (!n.isNullOrBlank()) return n
        }
        if (rootDocId.isNotEmpty()) {
            try {
                val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, rootDocId)
                contentResolver.query(
                    docUri,
                    arrayOf(DocumentsContract.Document.COLUMN_DISPLAY_NAME),
                    null,
                    null,
                    null
                )?.use { cursor ->
                    if (cursor.moveToFirst()) {
                        val name = cursor.getString(0)
                        if (!name.isNullOrBlank()) return name
                    }
                }
            } catch (_: Throwable) {
            }
        }
        return rootDocId.substringAfterLast(':').substringAfterLast('/').ifBlank {
            treeUri.lastPathSegment?.substringAfterLast(':')?.substringAfterLast('/')?.ifBlank { "Folder" } ?: "Folder"
        }
    }

    fun scanAllFiles(
        skipHidden: Boolean = true,
        isCancelled: () -> Boolean = { false },
        onBatch: ((Int, Long) -> Unit)? = null
    ): List<FileEntryMeta> {
        val direct = directRootDir
        if (direct != null) {
            return scanAllFilesDirectPosix(direct, skipHidden, isCancelled, onBatch)
        }
        return scanAllFilesSaf(skipHidden, isCancelled, onBatch)
    }

    /**
     * Multi-threaded native POSIX directory scanner (zero Binder IPC overhead)
     * with symlink cycle protection and cooperative cancellation.
     */
    private fun scanAllFilesDirectPosix(
        rootDir: File,
        skipHidden: Boolean,
        isCancelled: () -> Boolean,
        onBatch: ((Int, Long) -> Unit)?
    ): List<FileEntryMeta> {
        val collected = ConcurrentLinkedQueue<FileEntryMeta>()
        val count = AtomicInteger(0)
        val totalBytes = AtomicLong(0L)
        val visitedCanonicalDirs = ConcurrentHashMap.newKeySet<String>()
        try {
            visitedCanonicalDirs.add(rootDir.canonicalPath)
        } catch (_: Throwable) {
        }

        val topChildren = try { rootDir.listFiles() } catch (_: Throwable) { null } ?: return emptyList()

        val subDirs = ArrayList<Pair<String, File>>()
        for (child in topChildren) {
            if (isCancelled()) return emptyList()
            val name = child.name ?: continue
            if (name == MANIFEST_NAME) continue
            if (skipHidden && name.startsWith(".")) continue
            try {
                if (child.isDirectory) {
                    val canon = try { child.canonicalPath } catch (_: Throwable) { child.absolutePath }
                    if (visitedCanonicalDirs.add(canon)) {
                        subDirs.add(name to child)
                    }
                } else if (child.isFile) {
                    val len = child.length()
                    collected.add(FileEntryMeta(name, len, child.lastModified()))
                    val c = count.incrementAndGet()
                    val tb = totalBytes.addAndGet(len)
                    if (c % 500 == 0) onBatch?.invoke(c, tb)
                }
            } catch (_: Throwable) {
            }
        }

        if (subDirs.isNotEmpty() && !isCancelled()) {
            val workerCount = subDirs.size.coerceIn(1, 4)
            val pool = Executors.newFixedThreadPool(workerCount) { r ->
                Thread(r, "SyncBridge-PosixScan").apply { isDaemon = true }
            }
            val dirQueue = ConcurrentLinkedQueue(subDirs)
            val activeWorkers = AtomicInteger(workerCount)
            val latch = java.util.concurrent.CountDownLatch(workerCount)

            for (w in 0 until workerCount) {
                pool.execute {
                    try {
                        val localStack = ArrayDeque<Pair<String, File>>()
                        while (!isCancelled()) {
                            val item = localStack.removeFirstOrNull() ?: dirQueue.poll() ?: break
                            val (prefix, dir) = item
                            val children = try { dir.listFiles() } catch (_: Throwable) { null } ?: continue
                            for (f in children) {
                                if (isCancelled()) break
                                val fname = f.name ?: continue
                                if (fname == MANIFEST_NAME) continue
                                if (skipHidden && fname.startsWith(".")) continue
                                val rel = "$prefix/$fname"
                                try {
                                    if (f.isDirectory) {
                                        val canon = try { f.canonicalPath } catch (_: Throwable) { f.absolutePath }
                                        if (visitedCanonicalDirs.add(canon)) {
                                            if (dirQueue.size < 64) dirQueue.offer(rel to f)
                                            else localStack.addFirst(rel to f)
                                        }
                                    } else if (f.isFile) {
                                        val len = f.length()
                                        collected.add(FileEntryMeta(rel, len, f.lastModified()))
                                        val c = count.incrementAndGet()
                                        val tb = totalBytes.addAndGet(len)
                                        if (c % 500 == 0) onBatch?.invoke(c, tb)
                                    }
                                } catch (_: Throwable) {
                                }
                            }
                        }
                    } catch (_: Throwable) {
                    } finally {
                        activeWorkers.decrementAndGet()
                        latch.countDown()
                    }
                }
            }
            try {
                while (!latch.await(120, java.util.concurrent.TimeUnit.MILLISECONDS)) {
                    if (isCancelled()) break
                }
            } catch (_: InterruptedException) {
            } finally {
                if (isCancelled()) pool.shutdownNow() else pool.shutdown()
            }
        }

        if (isCancelled()) return emptyList()
        val sorted = collected.toMutableList()
        sorted.sortBy { it.relativePath }
        onBatch?.invoke(sorted.size, totalBytes.get())
        return sorted
    }

    /**
     * Fast breadth-first SAF tree scan via ContentResolver.query() without DocumentFile wrappers.
     */
    private fun scanAllFilesSaf(
        skipHidden: Boolean,
        isCancelled: () -> Boolean,
        onBatch: ((Int, Long) -> Unit)?
    ): List<FileEntryMeta> {
        if (rootDocId.isEmpty()) return emptyList()
        synchronized(dirCacheLock) {
            dirIdCache.clear()
            dirIdCache[""] = rootDocId
        }
        synchronized(fileCacheLock) {
            fileIdCache.clear()
            scannedParentDirs.clear()
        }

        val results = ArrayList<FileEntryMeta>(1024)
        val queue = ArrayDeque<Pair<String, String>>()
        val visitedDocIds = HashSet<String>()
        visitedDocIds.add(rootDocId)
        queue.add("" to rootDocId)
        var totalBytes = 0L

        while (queue.isNotEmpty() && !isCancelled()) {
            val (prefix, parentDocId) = queue.removeFirst()
            try {
                val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentDocId)
                contentResolver.query(childrenUri, SCAN_PROJECTION, null, null, null)?.use { cursor ->
                    val idxId = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DOCUMENT_ID)
                    val idxName = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DISPLAY_NAME)
                    val idxMime = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_MIME_TYPE)
                    val idxSize = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_SIZE)
                    val idxMtime = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)

                    while (cursor.moveToNext() && !isCancelled()) {
                        try {
                            val docId = if (idxId >= 0) cursor.getString(idxId) ?: continue else continue
                            val name = if (idxName >= 0) cursor.getString(idxName) ?: continue else continue
                            if (name == MANIFEST_NAME) continue
                            if (skipHidden && name.startsWith(".")) continue
                            val mime = if (idxMime >= 0) cursor.getString(idxMime) ?: "" else ""
                            val relPath = if (prefix.isEmpty()) name else "$prefix/$name"

                            if (mime == DIR_MIME) {
                                if (visitedDocIds.add(docId)) {
                                    putCachedDirId(relPath, docId)
                                    queue.add(relPath to docId)
                                }
                            } else {
                                val size = if (idxSize >= 0 && !cursor.isNull(idxSize)) cursor.getLong(idxSize) else 0L
                                val mtime = if (idxMtime >= 0 && !cursor.isNull(idxMtime)) cursor.getLong(idxMtime) else 0L
                                putCachedFileId(relPath, docId)
                                results.add(FileEntryMeta(relativePath = relPath, size = size, lastModified = mtime))
                                totalBytes += size
                                if (results.size % 500 == 0) {
                                    onBatch?.invoke(results.size, totalBytes)
                                }
                            }
                        } catch (_: Throwable) {
                        }
                    }
                }
                markParentDirScanned(prefix)
            } catch (_: Throwable) {
                // Skip individual unreadable subfolders or transient DocumentProvider errors
            }
        }

        if (isCancelled()) return emptyList()
        results.sortBy { it.relativePath }
        onBatch?.invoke(results.size, totalBytes)
        return results
    }

    private fun findChildDocId(parentDocId: String, childName: String): Pair<String, String>? {
        return try {
            val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentDocId)
            contentResolver.query(
                childrenUri,
                arrayOf(
                    DocumentsContract.Document.COLUMN_DOCUMENT_ID,
                    DocumentsContract.Document.COLUMN_DISPLAY_NAME,
                    DocumentsContract.Document.COLUMN_MIME_TYPE
                ),
                null,
                null,
                null
            )?.use { cursor ->
                while (cursor.moveToNext()) {
                    val id = cursor.getString(0) ?: continue
                    val name = cursor.getString(1) ?: continue
                    if (name == childName) {
                        val mime = cursor.getString(2) ?: ""
                        return id to mime
                    }
                }
            }
            null
        } catch (_: Throwable) {
            null
        }
    }

    private fun ensureParentDirDocId(segments: List<String>): String {
        if (segments.isEmpty()) return rootDocId
        synchronized(dirCreateLock) {
            var currentDocId = rootDocId
            var key = ""
            for (seg in segments) {
                key = if (key.isEmpty()) seg else "$key/$seg"
                val cached = getCachedDirId(key)
                if (cached != null) {
                    currentDocId = cached
                    continue
                }
                val found = findChildDocId(currentDocId, seg)
                if (found != null && found.second == DIR_MIME) {
                    putCachedDirId(key, found.first)
                    currentDocId = found.first
                    continue
                }
                val parentUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, currentDocId)
                val createdUri = DocumentsContract.createDocument(contentResolver, parentUri, DIR_MIME, seg)
                    ?: throw IllegalStateException("フォルダ作成に失敗しました: $key")
                val createdId = DocumentsContract.getDocumentId(createdUri)
                putCachedDirId(key, createdId)
                markParentDirScanned(key)
                currentDocId = createdId
            }
            return currentDocId
        }
    }

    private fun resolveExistingFileDocId(relativePath: String): String? {
        getCachedFileId(relativePath)?.let { return it }
        val parts = relativePath.split('/').filter { it.isNotEmpty() }
        if (parts.isEmpty()) return null
        val fileName = parts.last()
        var currentDocId = rootDocId
        var key = ""
        for (i in 0 until parts.size - 1) {
            val seg = parts[i]
            key = if (key.isEmpty()) seg else "$key/$seg"
            val cached = getCachedDirId(key)
            if (cached != null) {
                currentDocId = cached
            } else {
                val found = findChildDocId(currentDocId, seg) ?: return null
                if (found.second != DIR_MIME) return null
                putCachedDirId(key, found.first)
                currentDocId = found.first
            }
        }
        val child = findChildDocId(currentDocId, fileName) ?: return null
        if (child.second == DIR_MIME) return null
        putCachedFileId(relativePath, child.first)
        return child.first
    }

    fun openWriteChannel(relativePath: String): Pair<AutoCloseable, FileChannel> {
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null) {
            val parent = directTarget.parentFile
            if (parent != null && !parent.exists()) {
                synchronized(dirCreateLock) {
                    if (!parent.exists()) parent.mkdirs()
                }
            }
            val raf = RandomAccessFile(directTarget, "rw")
            val channel = raf.channel
            channel.truncate(0L)
            val handle = AutoCloseable {
                try {
                    channel.close()
                } finally {
                    raf.close()
                }
            }
            return handle to channel
        }

        val parts = relativePath.split('/').filter { it.isNotEmpty() }
        require(parts.isNotEmpty()) { "無効な相対パス: $relativePath" }
        val fileName = parts.last()
        val parentSegments = parts.dropLast(1)
        val parentKey = parentSegments.joinToString("/")
        val parentDocId = ensureParentDirDocId(parentSegments)

        val cachedExisting = getCachedFileId(relativePath)
        val existingDocId = cachedExisting ?: if (!isParentDirScanned(parentKey)) {
            findChildDocId(parentDocId, fileName)?.takeIf { it.second != DIR_MIME }?.first
        } else {
            null
        }

        val targetDocId = if (existingDocId != null) {
            putCachedFileId(relativePath, existingDocId)
            existingDocId
        } else {
            val parentUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, parentDocId)
            val createdUri = DocumentsContract.createDocument(
                contentResolver,
                parentUri,
                "application/octet-stream",
                fileName
            ) ?: throw IllegalStateException("ファイル作成に失敗しました: $relativePath")
            val createdId = DocumentsContract.getDocumentId(createdUri)
            putCachedFileId(relativePath, createdId)
            createdId
        }

        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, targetDocId)
        val pfd = contentResolver.openFileDescriptor(docUri, "wt")
            ?: contentResolver.openFileDescriptor(docUri, "w")
            ?: throw IllegalStateException("FileDescriptor を開けません: $relativePath")

        val fos = try {
            java.io.FileOutputStream(pfd.fileDescriptor)
        } catch (t: Throwable) {
            try { pfd.close() } catch (_: Throwable) {}
            throw t
        }
        val channel = fos.channel
        try {
            channel.truncate(0L)
        } catch (_: Throwable) {
        }
        val handle = AutoCloseable {
            try {
                channel.close()
            } finally {
                try {
                    fos.close()
                } finally {
                    pfd.close()
                }
            }
        }
        return handle to channel
    }

    fun openReadChannel(relativePath: String): Pair<AutoCloseable, FileChannel> {
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists() && directTarget.isFile) {
            val fis = FileInputStream(directTarget)
            val channel = fis.channel
            val handle = AutoCloseable {
                try {
                    channel.close()
                } finally {
                    fis.close()
                }
            }
            return handle to channel
        }

        val docId = resolveExistingFileDocId(relativePath)
            ?: throw IllegalStateException("読み取り対象ファイルが見つかりません: $relativePath")
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
        val pfd = contentResolver.openFileDescriptor(docUri, "r")
            ?: throw IllegalStateException("読み取り用 FileDescriptor を開けません: $relativePath")
        val fis = try {
            FileInputStream(pfd.fileDescriptor)
        } catch (t: Throwable) {
            try { pfd.close() } catch (_: Throwable) {}
            throw t
        }
        val channel = fis.channel
        val handle = AutoCloseable {
            try {
                channel.close()
            } finally {
                try {
                    fis.close()
                } finally {
                    pfd.close()
                }
            }
        }
        return handle to channel
    }

    /**
     * Streams a staged file from fast internal storage directly into the destination file
     * sequentially using a reusable Direct ByteBuffer. Returns (bytesWritten, effectiveLastModifiedMs).
     */
    fun writeFromLocalFile(
        relativePath: String,
        sourceFile: File,
        pool: DirectBufferPool,
        lastModifiedMs: Long,
        onBytes: ((Long) -> Unit)? = null,
        isCancelled: () -> Boolean = { false }
    ): Pair<Long, Long> {
        val (outHandle, outChannel) = openWriteChannel(relativePath)
        var totalWritten = 0L
        outHandle.use {
            val srcSize = sourceFile.length().coerceAtLeast(0L)
            if (srcSize > 0L) {
                val cap = srcSize.coerceIn(16L * 1024L, 1024L * 1024L).toInt()
                val pooled = pool.acquire(cap)
                try {
                    val buf = pooled.buffer
                    FileInputStream(sourceFile).use { fis ->
                        val inCh = fis.channel
                        while (!isCancelled()) {
                            buf.clear()
                            val n = inCh.read(buf)
                            if (n <= 0) break
                            buf.flip()
                            while (buf.hasRemaining()) {
                                outChannel.write(buf)
                            }
                            totalWritten += n
                            onBytes?.invoke(n.toLong())
                        }
                    }
                    if (isCancelled()) {
                        throw java.util.concurrent.CancellationException("SD commit cancelled")
                    }
                } finally {
                    pooled.release()
                }
            }
        }
        val effectiveMtime = preserveLastModified(relativePath, lastModifiedMs)
        return totalWritten to effectiveMtime
    }

    fun preserveLastModified(relativePath: String, lastModifiedMs: Long): Long {
        if (lastModifiedMs <= 0L) return getFileLastModified(relativePath)
        val target = resolvePhysicalFileBestEffort(relativePath)
        if (target != null && target.exists()) {
            try {
                target.setLastModified(lastModifiedMs)
            } catch (_: Throwable) {
            }
            val actual = try { target.lastModified() } catch (_: Throwable) { 0L }
            if (actual > 0L) return actual
        }
        return getFileLastModified(relativePath)
    }

    fun getFileLastModified(relativePath: String, fallbackMs: Long = System.currentTimeMillis()): Long {
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists()) {
            val mtime = try { directTarget.lastModified() } catch (_: Throwable) { 0L }
            if (mtime > 0L) return mtime
        }
        val docId = resolveExistingFileDocId(relativePath)
        if (docId != null) {
            val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
            try {
                contentResolver.query(
                    docUri,
                    arrayOf(DocumentsContract.Document.COLUMN_LAST_MODIFIED),
                    null,
                    null,
                    null
                )?.use { cursor ->
                    if (cursor.moveToFirst() && !cursor.isNull(0)) {
                        val mtime = cursor.getLong(0)
                        if (mtime > 0L) return mtime
                    }
                }
            } catch (_: Throwable) {
            }
        }
        return fallbackMs
    }

    fun deleteRelativeFile(relativePath: String): Boolean {
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists()) {
            return try { directTarget.delete() } catch (_: Throwable) { false }
        }
        val docId = resolveExistingFileDocId(relativePath) ?: return false
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
        removeCachedFileId(relativePath)
        return try { DocumentsContract.deleteDocument(contentResolver, docUri) } catch (_: Throwable) { false }
    }

    fun createSubDirectory(parentRelPath: String, folderName: String): String {
        val sanitized = folderName.trim()
            .replace('\\', '/')
            .split('/')
            .filter { it.isNotBlank() && it != "." && it != ".." }
        require(sanitized.isNotEmpty()) { "フォルダ名が無効です" }
        for (seg in sanitized) {
            require(!seg.contains('\u0000')) { "フォルダ名に無効な文字が含まれています" }
        }
        val parentParts = parentRelPath.trim()
            .replace('\\', '/')
            .split('/')
            .filter { it.isNotBlank() && it != "." && it != ".." }
        val allSegments = parentParts + sanitized
        val fullRel = allSegments.joinToString("/")

        val directRoot = directRootDir
        if (directRoot != null) {
            var cur = directRoot
            for (seg in allSegments) {
                cur = File(cur, seg)
            }
            synchronized(dirCreateLock) {
                if (!cur.exists() && !cur.mkdirs()) {
                    throw IllegalStateException("フォルダを作成できませんでした: $fullRel")
                }
                if (!cur.isDirectory) {
                    throw IllegalStateException("同名のファイルが既に存在します: $fullRel")
                }
            }
            return fullRel
        }

        ensureParentDirDocId(allSegments)
        return fullRel
    }

    fun resolveDirectFileForRead(relativePath: String): File? {
        val f = resolveDirectChildFile(relativePath) ?: return null
        return if (f.exists() && f.isFile && f.canRead()) f else null
    }

    fun openReadInputStream(relativePath: String): java.io.InputStream {
        val directTarget = resolveDirectFileForRead(relativePath)
        if (directTarget != null) {
            return FileInputStream(directTarget)
        }
        val docId = resolveExistingFileDocId(relativePath)
            ?: throw IllegalStateException("読み取り対象ファイルが見つかりません: $relativePath")
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
        return contentResolver.openInputStream(docUri)
            ?: throw IllegalStateException("入力ストリームを開けません: $relativePath")
    }

    data class ZipEntryInfo(
        val entryPath: String,
        val size: Long,
        val lastModified: Long,
        val isDirectory: Boolean
    )

    private fun sanitizeZipEntryPath(rawName: String?): String? {
        if (rawName.isNullOrBlank()) return null
        val normalized = rawName.replace('\\', '/').trimStart('/')
        if (normalized.isEmpty() || normalized.contains('\u0000')) return null
        val parts = normalized.split('/').filter { it.isNotEmpty() && it != "." }
        if (parts.isEmpty() || parts.any { it == ".." }) return null
        if (parts[0].contains(':')) return null
        return parts.joinToString("/")
    }

    fun listZipEntries(zipRelativePath: String): List<ZipEntryInfo> {
        val directFile = resolveDirectFileForRead(zipRelativePath)
        if (directFile != null) {
            val out = ArrayList<ZipEntryInfo>()
            java.util.zip.ZipFile(directFile).use { zf ->
                val entries = zf.entries()
                while (entries.hasMoreElements()) {
                    val entry = entries.nextElement()
                    val clean = sanitizeZipEntryPath(entry.name) ?: continue
                    val mtime = if (entry.time > 0L) entry.time else System.currentTimeMillis()
                    out.add(
                        ZipEntryInfo(
                            entryPath = clean,
                            size = entry.size.coerceAtLeast(0L),
                            lastModified = mtime,
                            isDirectory = entry.isDirectory
                        )
                    )
                }
            }
            out.sortBy { it.entryPath }
            return out
        }

        val out = ArrayList<ZipEntryInfo>()
        java.util.zip.ZipInputStream(java.io.BufferedInputStream(openReadInputStream(zipRelativePath), 64 * 1024)).use { zis ->
            while (true) {
                val entry = zis.nextEntry ?: break
                val clean = sanitizeZipEntryPath(entry.name)
                if (clean != null) {
                    val mtime = if (entry.time > 0L) entry.time else System.currentTimeMillis()
                    out.add(
                        ZipEntryInfo(
                            entryPath = clean,
                            size = entry.size.coerceAtLeast(0L),
                            lastModified = mtime,
                            isDirectory = entry.isDirectory
                        )
                    )
                }
                zis.closeEntry()
            }
        }
        out.sortBy { it.entryPath }
        return out
    }

    /**
     * Post-write SHA-256 verification reading straight into a Direct ByteBuffer
     * and feeding MessageDigest.update(ByteBuffer) without copying to a heap byte[].
     */
    fun computeSha256Direct(
        relativePath: String,
        pool: DirectBufferPool,
        expectedSizeHint: Long = 256L * 1024L,
        isCancelled: () -> Boolean = { false }
    ): Pair<Long, String> {
        val (handle, channel) = openReadChannel(relativePath)
        handle.use {
            val digest = MessageDigest.getInstance("SHA-256")
            val acquireCap = if (expectedSizeHint <= 0L) {
                16 * 1024
            } else {
                expectedSizeHint.coerceIn(4L * 1024L, 1024L * 1024L).toInt()
            }
            val pooled = pool.acquire(acquireCap)
            try {
                val direct = pooled.buffer
                var totalRead = 0L
                while (!isCancelled()) {
                    direct.clear()
                    val n = channel.read(direct)
                    if (n <= 0) break
                    totalRead += n
                    direct.flip()
                    digest.update(direct)
                }
                if (isCancelled()) {
                    throw java.util.concurrent.CancellationException("SHA-256 computation cancelled")
                }
                val hex = bytesToHex(digest.digest())
                return totalRead to hex
            } finally {
                pooled.release()
            }
        }
    }

    fun readManifest(): MutableMap<String, ManifestEntry> {
        val out = LinkedHashMap<String, ManifestEntry>()
        val jsonText = if (directRootDir != null) {
            val mf = File(directRootDir, MANIFEST_NAME)
            if (!mf.exists() || !mf.isFile) return out
            try {
                mf.readText(Charsets.UTF_8)
            } catch (_: Throwable) {
                return out
            }
        } else {
            try {
                val found = findChildDocId(rootDocId, MANIFEST_NAME) ?: return out
                if (found.second == DIR_MIME) return out
                val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, found.first)
                contentResolver.openInputStream(docUri)?.bufferedReader(Charsets.UTF_8)?.use {
                    it.readText()
                } ?: return out
            } catch (_: Throwable) {
                return out
            }
        }

        return try {
            val root = JSONObject(jsonText)
            val entriesObj = root.optJSONObject("entries") ?: root
            val keys = entriesObj.keys()
            while (keys.hasNext()) {
                val k = keys.next()
                val item = entriesObj.optJSONObject(k) ?: continue
                out[k] = ManifestEntry.fromJson(item)
            }
            out
        } catch (_: Throwable) {
            out
        }
    }

    fun writeManifest(entries: Map<String, ManifestEntry>) {
        val root = JSONObject()
        root.put("version", 1)
        root.put("updatedAt", System.currentTimeMillis())
        val entriesObj = JSONObject()
        for ((k, v) in entries) {
            entriesObj.put(k, v.toJson())
        }
        root.put("entries", entriesObj)
        val bytes = root.toString().toByteArray(Charsets.UTF_8)
        val (handle, channel) = openWriteChannel(MANIFEST_NAME)
        handle.use {
            val buf = ByteBuffer.wrap(bytes)
            while (buf.hasRemaining()) {
                channel.write(buf)
            }
        }
    }
}
