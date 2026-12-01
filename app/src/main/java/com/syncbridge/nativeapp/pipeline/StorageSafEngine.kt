package com.syncbridge.nativeapp.pipeline

import android.content.ContentResolver
import android.net.Uri
import android.provider.DocumentsContract
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.ManifestEntry
import org.json.JSONObject
import java.io.FileInputStream
import java.io.FileOutputStream
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.security.MessageDigest
import java.util.Collections
import java.util.LinkedHashMap

/**
 * High-speed Storage Access Framework (SAF) engine:
 * - Traverses directories directly via DocumentsContract.buildChildDocumentsUriUsingTree + ContentResolver.query
 *   (avoiding slow DocumentFile wrapper allocations).
 * - Opens ParcelFileDescriptor + FileChannel and transfers directly using Direct ByteBuffers
 *   (ByteBuffer.allocateDirect) without intermediate heap copies.
 * - Bounds directory documentId LRU cache to 2,048 entries to prevent memory/binder bloat on huge trees.
 */
class StorageSafEngine(
    private val contentResolver: ContentResolver,
    private val treeUri: Uri
) {
    companion object {
        private const val DIR_MIME = DocumentsContract.Document.MIME_TYPE_DIR
        private const val MANIFEST_NAME = ".syncbridge-manifest.json"
        private const val MAX_DIR_CACHE_ENTRIES = 2048
        private const val MAX_FILE_CACHE_ENTRIES = 4096

        private val SCAN_PROJECTION = arrayOf(
            DocumentsContract.Document.COLUMN_DOCUMENT_ID,
            DocumentsContract.Document.COLUMN_DISPLAY_NAME,
            DocumentsContract.Document.COLUMN_MIME_TYPE,
            DocumentsContract.Document.COLUMN_SIZE,
            DocumentsContract.Document.COLUMN_LAST_MODIFIED
        )
    }

    private val rootDocId: String = DocumentsContract.getTreeDocumentId(treeUri)

    private val dirIdCache: MutableMap<String, String> = Collections.synchronizedMap(
        object : LinkedHashMap<String, String>(256, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                return size > MAX_DIR_CACHE_ENTRIES
            }
        }
    )

    private val fileIdCache: MutableMap<String, String> = Collections.synchronizedMap(
        object : LinkedHashMap<String, String>(512, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, String>?): Boolean {
                return size > MAX_FILE_CACHE_ENTRIES
            }
        }
    )

    init {
        dirIdCache[""] = rootDocId
    }

    fun getRootFolderName(): String {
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

    /**
     * Fast breadth-first SAF tree scan via ContentResolver.query() without DocumentFile wrappers.
     */
    fun scanAllFiles(
        skipHidden: Boolean = true,
        onBatch: ((Int, Long) -> Unit)? = null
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

        val fos = FileOutputStream(pfd.fileDescriptor)
        val channel = fos.channel
        try {
            channel.truncate(0L)
        } catch (_: Throwable) {
            // Best-effort truncate if "wt" already truncated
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

    fun deleteRelativeFile(relativePath: String): Boolean {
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
        val found = findChildDocId(rootDocId, MANIFEST_NAME) ?: return out
        if (found.second == DIR_MIME) return out
        val docUri = DocumentsContract.buildDocumentUriUsingTree(treeUri, found.first)
        val jsonText = contentResolver.openInputStream(docUri)?.bufferedReader(Charsets.UTF_8)?.use {
            it.readText()
        } ?: return out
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
