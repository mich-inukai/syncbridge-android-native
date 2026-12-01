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
import java.util.Collections
import java.util.LinkedHashMap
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
        private const val MAX_DIR_CACHE_ENTRIES = 4096
        private const val MAX_FILE_CACHE_ENTRIES = 8192

        private val SCAN_PROJECTION = arrayOf(
            DocumentsContract.Document.COLUMN_DOCUMENT_ID,
            DocumentsContract.Document.COLUMN_DISPLAY_NAME,
            DocumentsContract.Document.COLUMN_MIME_TYPE,
            DocumentsContract.Document.COLUMN_SIZE,
            DocumentsContract.Document.COLUMN_LAST_MODIFIED
        )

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
    private val rootDocId: String = DocumentsContract.getTreeDocumentId(treeUri)
    private val directRootDir: File? = resolveDirectRootDir()
    private val dirCreateLock = Any()

    val ioMode: StorageIoMode =
        if (directRootDir != null) StorageIoMode.DIRECT_POSIX else StorageIoMode.SAF_BINDER

    private val dirIdCache: MutableMap<String, String> = Collections.synchronizedMap(
        object : LinkedHashMap<String, String>(512, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                return size > MAX_DIR_CACHE_ENTRIES
            }
        }
    )

    private val fileIdCache: MutableMap<String, String> = Collections.synchronizedMap(
        object : LinkedHashMap<String, String>(1024, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                return size > MAX_FILE_CACHE_ENTRIES
            }
        }
    )

    init {
        dirIdCache[""] = rootDocId
    }

    @Suppress("DEPRECATION")
    private fun resolveDirectRootDir(): File? {
        if (!hasAllFilesAccess(appContext)) return null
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

    fun getRootFolderName(): String {
        directRootDir?.let { dir ->
            val n = dir.name
            if (!n.isNullOrBlank()) return n
        }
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
        return rootDocId.substringAfterLast(':').substringAfterLast('/').ifBlank { "Folder" }
    }

    fun scanAllFiles(
        skipHidden: Boolean = true,
        onBatch: ((Int, Long) -> Unit)? = null
    ): List<FileEntryMeta> {
        val direct = directRootDir
        if (direct != null) {
            return scanAllFilesDirectPosix(direct, skipHidden, onBatch)
        }
        return scanAllFilesSaf(skipHidden, onBatch)
    }

    /**
     * Multi-threaded native POSIX directory scanner (zero Binder IPC overhead).
     */
    private fun scanAllFilesDirectPosix(
        rootDir: File,
        skipHidden: Boolean,
        onBatch: ((Int, Long) -> Unit)?
    ): List<FileEntryMeta> {
        val collected = ConcurrentLinkedQueue<FileEntryMeta>()
        val count = AtomicInteger(0)
        val totalBytes = AtomicLong(0L)
        val topChildren = rootDir.listFiles() ?: return emptyList()

        val subDirs = ArrayList<Pair<String, File>>()
        for (child in topChildren) {
            val name = child.name
            if (name == MANIFEST_NAME) continue
            if (skipHidden && name.startsWith(".")) continue
            if (child.isDirectory) {
                subDirs.add(name to child)
            } else if (child.isFile) {
                val len = child.length()
                collected.add(FileEntryMeta(name, len, child.lastModified()))
                val c = count.incrementAndGet()
                val tb = totalBytes.addAndGet(len)
                if (c % 500 == 0) onBatch?.invoke(c, tb)
            }
        }

        if (subDirs.isNotEmpty()) {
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
                        while (true) {
                            val item = localStack.removeFirstOrNull() ?: dirQueue.poll() ?: break
                            val (prefix, dir) = item
                            val children = dir.listFiles() ?: continue
                            for (f in children) {
                                val fname = f.name
                                if (fname == MANIFEST_NAME) continue
                                if (skipHidden && fname.startsWith(".")) continue
                                val rel = "$prefix/$fname"
                                if (f.isDirectory) {
                                    if (dirQueue.size < 64) dirQueue.offer(rel to f)
                                    else localStack.addFirst(rel to f)
                                } else if (f.isFile) {
                                    val len = f.length()
                                    collected.add(FileEntryMeta(rel, len, f.lastModified()))
                                    val c = count.incrementAndGet()
                                    val tb = totalBytes.addAndGet(len)
                                    if (c % 500 == 0) onBatch?.invoke(c, tb)
                                }
                            }
                        }
                    } finally {
                        activeWorkers.decrementAndGet()
                        latch.countDown()
                    }
                }
            }
            try {
                latch.await()
            } finally {
                pool.shutdown()
            }
        }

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
        onBatch: ((Int, Long) -> Unit)?
    ): List<FileEntryMeta> {
        dirIdCache.clear()
        fileIdCache.clear()
        dirIdCache[""] = rootDocId

        val results = ArrayList<FileEntryMeta>(1024)
        val queue = ArrayDeque<Pair<String, String>>()
        queue.add("" to rootDocId)
        var totalBytes = 0L

        while (queue.isNotEmpty()) {
            val (prefix, parentDocId) = queue.removeFirst()
            val childrenUri = DocumentsContract.buildChildDocumentsUriUsingTree(treeUri, parentDocId)
            contentResolver.query(childrenUri, SCAN_PROJECTION, null, null, null)?.use { cursor ->
                val idxId = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DOCUMENT_ID)
                val idxName = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_DISPLAY_NAME)
                val idxMime = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_MIME_TYPE)
                val idxSize = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_SIZE)
                val idxMtime = cursor.getColumnIndex(DocumentsContract.Document.COLUMN_LAST_MODIFIED)

                while (cursor.moveToNext()) {
                    val docId = if (idxId >= 0) cursor.getString(idxId) ?: continue else continue
                    val name = if (idxName >= 0) cursor.getString(idxName) ?: continue else continue
                    if (name == MANIFEST_NAME) continue
                    if (skipHidden && name.startsWith(".")) continue
                    val mime = if (idxMime >= 0) cursor.getString(idxMime) ?: "" else ""
                    val relPath = if (prefix.isEmpty()) name else "$prefix/$name"

                    if (mime == DIR_MIME) {
                        dirIdCache[relPath] = docId
                        queue.add(relPath to docId)
                    } else {
                        val size = if (idxSize >= 0 && !cursor.isNull(idxSize)) cursor.getLong(idxSize) else 0L
                        val mtime = if (idxMtime >= 0 && !cursor.isNull(idxMtime)) cursor.getLong(idxMtime) else 0L
                        fileIdCache[relPath] = docId
                        results.add(FileEntryMeta(relativePath = relPath, size = size, lastModified = mtime))
                        totalBytes += size
                        if (results.size % 500 == 0) {
                            onBatch?.invoke(results.size, totalBytes)
                        }
                    }
                }
            }
        }

        results.sortBy { it.relativePath }
        onBatch?.invoke(results.size, totalBytes)
        return results
    }

    private fun findChildDocId(parentDocId: String, childName: String): Pair<String, String>? {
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
        return null
    }

    private fun ensureParentDirDocId(segments: List<String>): String {
        if (segments.isEmpty()) return rootDocId
        synchronized(dirCreateLock) {
            var currentDocId = rootDocId
            var key = ""
            for (seg in segments) {
                key = if (key.isEmpty()) seg else "$key/$seg"
                val cached = dirIdCache[key]
                if (cached != null) {
                    currentDocId = cached
                    continue
                }
                val found = findChildDocId(currentDocId, seg)
                if (found != null && found.second == DIR_MIME) {
                    dirIdCache[key] = found.first
                    currentDocId = found.first
                    continue
                }
                val parentUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, currentDocId)
                val createdUri = DocumentsContract.createDocument(contentResolver, parentUri, DIR_MIME, seg)
                    ?: throw IllegalStateException("フォルダ作成に失敗しました: $key")
                val createdId = DocumentsContract.getDocumentId(createdUri)
                dirIdCache[key] = createdId
                currentDocId = createdId
            }
            return currentDocId
        }
    }

    private fun resolveExistingFileDocId(relativePath: String): String? {
        fileIdCache[relativePath]?.let { return it }
        val parts = relativePath.split('/').filter { it.isNotEmpty() }
        if (parts.isEmpty()) return null
        val fileName = parts.last()
        var currentDocId = rootDocId
        var key = ""
        for (i in 0 until parts.size - 1) {
            val seg = parts[i]
            key = if (key.isEmpty()) seg else "$key/$seg"
            val cached = dirIdCache[key]
            if (cached != null) {
                currentDocId = cached
            } else {
                val found = findChildDocId(currentDocId, seg) ?: return null
                if (found.second != DIR_MIME) return null
                dirIdCache[key] = found.first
                currentDocId = found.first
            }
        }
        val child = findChildDocId(currentDocId, fileName) ?: return null
        if (child.second == DIR_MIME) return null
        fileIdCache[relativePath] = child.first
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
        val parentDocId = ensureParentDirDocId(parts.dropLast(1))

        val existingDocId = fileIdCache[relativePath] ?: findChildDocId(parentDocId, fileName)
            ?.takeIf { it.second != DIR_MIME }?.first

        val targetDocId = if (existingDocId != null) {
            fileIdCache[relativePath] = existingDocId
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
            fileIdCache[relativePath] = createdId
            createdId
        }

        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, targetDocId)
        val pfd = contentResolver.openFileDescriptor(docUri, "wt")
            ?: contentResolver.openFileDescriptor(docUri, "w")
            ?: throw IllegalStateException("FileDescriptor を開けません: $relativePath")

        val fos = java.io.FileOutputStream(pfd.fileDescriptor)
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
        val fis = FileInputStream(pfd.fileDescriptor)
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

    fun preserveLastModified(relativePath: String, lastModifiedMs: Long): Long {
        if (lastModifiedMs <= 0L) return System.currentTimeMillis()
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists()) {
            try {
                if (directTarget.setLastModified(lastModifiedMs)) {
                    return lastModifiedMs
                }
            } catch (_: Throwable) {
            }
        }
        return System.currentTimeMillis()
    }

    fun deleteRelativeFile(relativePath: String): Boolean {
        val directTarget = resolveDirectChildFile(relativePath)
        if (directTarget != null && directTarget.exists()) {
            return directTarget.delete()
        }
        val docId = resolveExistingFileDocId(relativePath) ?: return false
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, docId)
        fileIdCache.remove(relativePath)
        return DocumentsContract.deleteDocument(contentResolver, docUri)
    }

    /**
     * Post-write SHA-256 verification reading straight into a Direct ByteBuffer
     * and feeding MessageDigest.update(ByteBuffer) without copying to a heap byte[].
     */
    fun computeSha256Direct(relativePath: String, pool: DirectBufferPool): Pair<Long, String> {
        val (handle, channel) = openReadChannel(relativePath)
        handle.use {
            val digest = MessageDigest.getInstance("SHA-256")
            val pooled = pool.acquire(1024 * 1024)
            try {
                val direct = pooled.buffer
                var totalRead = 0L
                while (true) {
                    direct.clear()
                    val n = channel.read(direct)
                    if (n <= 0) break
                    totalRead += n
                    direct.flip()
                    digest.update(direct)
                }
                val hex = digest.digest().joinToString("") { b -> "%02x".format(b) }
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
            val found = findChildDocId(rootDocId, MANIFEST_NAME) ?: return out
            if (found.second == DIR_MIME) return out
            val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, found.first)
            contentResolver.openInputStream(docUri)?.bufferedReader(Charsets.UTF_8)?.use {
                it.readText()
            } ?: return out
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
