package com.syncbridge.nativeapp.pipeline

import com.syncbridge.nativeapp.protocol.FileEntryMeta
import java.io.BufferedInputStream
import java.io.InputStream
import java.nio.ByteBuffer
import java.util.zip.ZipFile
import java.util.zip.ZipInputStream

/**
 * Direct local dual-pane file copy/move and ZIP extraction helper.
 *
 * CRITICAL DESIGN RULE:
 * Local self-device copy/move and ZIP extraction ALWAYS write directly into destEngine
 * (direct POSIX or SAF FileChannel) and NEVER use InternalStagingManager (staging cache).
 * Preserves EXIF/video capture timestamp (when preferred) or source lastModified.
 */
object LocalDualFilerOps {
    data class LocalOpResult(
        val copiedFiles: List<FileEntryMeta>,
        val deletedSourcePaths: List<String>,
        val skippedCount: Int,
        val failedMessages: List<String>,
        val totalBytesCopied: Long
    )

    data class CopyItemSpec(
        val relativePath: String,
        val isFolder: Boolean,
        val destRelativePath: String,
        val sourceLastModified: Long = 0L
    )

    fun copyOrMoveDirect(
        srcEngine: StorageSafEngine,
        destEngine: StorageSafEngine,
        sameTree: Boolean,
        srcAllFiles: List<FileEntryMeta>,
        items: List<CopyItemSpec>,
        move: Boolean,
        zipSourcePath: String?,
        destDirPrefix: String,
        preserveTimestamp: Boolean,
        preferCaptureTimestamp: Boolean,
        bufferPool: DirectBufferPool,
        isCancelled: () -> Boolean = { false },
        onProgress: ((done: Int, total: Int, activePath: String) -> Unit)? = null
    ): LocalOpResult {
        if (!zipSourcePath.isNullOrBlank()) {
            return extractFromZipDirect(
                srcEngine = srcEngine,
                destEngine = destEngine,
                zipSourcePath = zipSourcePath,
                items = items,
                destDirPrefix = destDirPrefix,
                preserveTimestamp = preserveTimestamp,
                preferCaptureTimestamp = preferCaptureTimestamp,
                isCancelled = isCancelled,
                onProgress = onProgress
            )
        }

        // Expand folders into concrete file jobs
        val jobs = ArrayList<Pair<FileEntryMeta, String>>()
        val srcMap = HashMap<String, FileEntryMeta>(srcAllFiles.size)
        for (f in srcAllFiles) srcMap[f.relativePath] = f

        for (spec in items) {
            if (spec.isFolder) {
                val folderPath = spec.relativePath.trim('/')
                val folderName = folderPath.substringAfterLast('/')
                val prefix = if (folderPath.isEmpty()) "" else "$folderPath/"
                val matched = srcAllFiles.filter {
                    if (prefix.isEmpty()) true else it.relativePath.startsWith(prefix)
                }
                for (f in matched) {
                    val tail = if (prefix.isEmpty()) f.relativePath else f.relativePath.removePrefix(prefix)
                    val destRel = joinRel(destDirPrefix, if (folderName.isEmpty()) tail else "$folderName/$tail")
                    jobs.add(f to destRel)
                }
            } else {
                val meta = srcMap[spec.relativePath]
                    ?: FileEntryMeta(spec.relativePath, 0L, spec.sourceLastModified)
                val destRel = spec.destRelativePath.ifBlank {
                    joinRel(destDirPrefix, spec.relativePath.substringAfterLast('/'))
                }
                jobs.add(meta to destRel)
            }
        }

        val copied = ArrayList<FileEntryMeta>(jobs.size)
        val deleted = ArrayList<String>()
        val failed = ArrayList<String>()
        var skipped = 0
        var totalBytes = 0L
        val total = jobs.size

        for (idx in jobs.indices) {
            if (isCancelled()) break
            val (srcMeta, destRel) = jobs[idx]
            onProgress?.invoke(idx + 1, total, srcMeta.relativePath)

            if (sameTree && srcMeta.relativePath == destRel) {
                skipped++
                continue
            }

            try {
                val captureMs = if (preserveTimestamp && preferCaptureTimestamp) {
                    try {
                        srcEngine.extractMediaCaptureTimeMs(srcMeta.relativePath)
                    } catch (_: Throwable) {
                        null
                    }
                } else {
                    null
                }
                val desiredMtime = when {
                    !preserveTimestamp -> 0L
                    captureMs != null && captureMs > 0L -> captureMs
                    srcMeta.lastModified > 0L -> srcMeta.lastModified
                    else -> srcEngine.getFileLastModified(srcMeta.relativePath, 0L)
                }

                val writtenBytes = copySingleFileDirect(
                    srcEngine = srcEngine,
                    srcRelPath = srcMeta.relativePath,
                    destEngine = destEngine,
                    destRelPath = destRel,
                    sizeHint = srcMeta.size,
                    bufferPool = bufferPool,
                    isCancelled = isCancelled
                )
                val effectiveMtime = if (desiredMtime > 0L) {
                    destEngine.preserveLastModified(destRel, desiredMtime)
                } else {
                    destEngine.getFileLastModified(destRel)
                }
                copied.add(FileEntryMeta(destRel, writtenBytes, effectiveMtime, srcMeta.hash))
                totalBytes += writtenBytes

                if (move) {
                    val okDel = try {
                        srcEngine.deleteRelativeFile(srcMeta.relativePath)
                    } catch (_: Throwable) {
                        false
                    }
                    if (okDel) {
                        deleted.add(srcMeta.relativePath)
                    } else {
                        failed.add("移動元削除失敗: ${srcMeta.relativePath}")
                    }
                }
            } catch (t: Throwable) {
                failed.add("${srcMeta.relativePath}: ${t.message ?: t.javaClass.simpleName}")
            }
        }

        return LocalOpResult(
            copiedFiles = copied,
            deletedSourcePaths = deleted,
            skippedCount = skipped,
            failedMessages = failed,
            totalBytesCopied = totalBytes
        )
    }

    private fun copySingleFileDirect(
        srcEngine: StorageSafEngine,
        srcRelPath: String,
        destEngine: StorageSafEngine,
        destRelPath: String,
        sizeHint: Long,
        bufferPool: DirectBufferPool,
        isCancelled: () -> Boolean
    ): Long {
        val (inHandle, inCh) = srcEngine.openReadChannel(srcRelPath)
        val (outHandle, outCh) = destEngine.openWriteChannel(destRelPath)
        var written = 0L
        inHandle.use {
            outHandle.use {
                val cap = if (sizeHint > 0L) {
                    sizeHint.coerceIn(16L * 1024L, 1024L * 1024L).toInt()
                } else {
                    256 * 1024
                }
                val pooled = bufferPool.acquire(cap)
                try {
                    val buf = pooled.buffer
                    while (!isCancelled()) {
                        buf.clear()
                        val n = inCh.read(buf)
                        if (n <= 0) break
                        buf.flip()
                        while (buf.hasRemaining()) {
                            outCh.write(buf)
                        }
                        written += n
                    }
                    if (isCancelled()) {
                        throw java.util.concurrent.CancellationException("ローカルコピーがキャンセルされました")
                    }
                } finally {
                    pooled.release()
                }
            }
        }
        return written
    }

    private fun extractFromZipDirect(
        srcEngine: StorageSafEngine,
        destEngine: StorageSafEngine,
        zipSourcePath: String,
        items: List<CopyItemSpec>,
        destDirPrefix: String,
        preserveTimestamp: Boolean,
        preferCaptureTimestamp: Boolean,
        isCancelled: () -> Boolean,
        onProgress: ((done: Int, total: Int, activePath: String) -> Unit)?
    ): LocalOpResult {
        val allEntries = srcEngine.listZipEntries(zipSourcePath).filter { !it.isDirectory }
        // Build map of zip entryPath -> destination relative path
        val targetMap = LinkedHashMap<String, Pair<String, Long>>()
        for (spec in items) {
            val cleanRel = spec.relativePath.trim('/')
            if (spec.isFolder) {
                val folderName = cleanRel.substringAfterLast('/')
                val prefix = if (cleanRel.isEmpty()) "" else "$cleanRel/"
                for (entry in allEntries) {
                    if (prefix.isEmpty() || entry.entryPath.startsWith(prefix)) {
                        val tail = if (prefix.isEmpty()) entry.entryPath else entry.entryPath.removePrefix(prefix)
                        val destRel = joinRel(destDirPrefix, if (folderName.isEmpty()) tail else "$folderName/$tail")
                        targetMap[entry.entryPath] = destRel to entry.lastModified
                    }
                }
            } else {
                val found = allEntries.find { it.entryPath == cleanRel }
                if (found != null) {
                    val destRel = spec.destRelativePath.ifBlank {
                        joinRel(destDirPrefix, cleanRel.substringAfterLast('/'))
                    }
                    targetMap[found.entryPath] = destRel to found.lastModified
                }
            }
        }

        val copied = ArrayList<FileEntryMeta>(targetMap.size)
        val failed = ArrayList<String>()
        var totalBytes = 0L
        val total = targetMap.size
        var doneCount = 0

        val directZipFile = srcEngine.resolveDirectFileForRead(zipSourcePath)
        if (directZipFile != null) {
            ZipFile(directZipFile).use { zf ->
                val entriesEnum = zf.entries()
                while (entriesEnum.hasMoreElements() && !isCancelled()) {
                    val ze = entriesEnum.nextElement()
                    if (ze.isDirectory) continue
                    val norm = sanitizePath(ze.name) ?: continue
                    val target = targetMap[norm] ?: continue
                    val (destRel, entryMtime) = target
                    doneCount++
                    onProgress?.invoke(doneCount, total, norm)
                    try {
                        val written = zf.getInputStream(ze).use { stream ->
                            writeStreamDirect(stream, destEngine, destRel, isCancelled)
                        }
                        val effectiveMtime = applyExtractedTimestamp(
                            destEngine = destEngine,
                            destRel = destRel,
                            entryMtime = entryMtime,
                            preserveTimestamp = preserveTimestamp,
                            preferCaptureTimestamp = preferCaptureTimestamp
                        )
                        copied.add(FileEntryMeta(destRel, written, effectiveMtime))
                        totalBytes += written
                    } catch (t: Throwable) {
                        failed.add("$norm: ${t.message ?: t.javaClass.simpleName}")
                    }
                }
            }
        } else {
            ZipInputStream(BufferedInputStream(srcEngine.openReadInputStream(zipSourcePath), 64 * 1024)).use { zis ->
                while (!isCancelled()) {
                    val ze = zis.nextEntry ?: break
                    val norm = sanitizePath(ze.name)
                    val target = if (!ze.isDirectory && norm != null) targetMap[norm] else null
                    if (target != null) {
                        val (destRel, entryMtime) = target
                        doneCount++
                        onProgress?.invoke(doneCount, total, norm!!)
                        try {
                            val written = writeStreamDirect(zis, destEngine, destRel, isCancelled)
                            val effectiveMtime = applyExtractedTimestamp(
                                destEngine = destEngine,
                                destRel = destRel,
                                entryMtime = entryMtime,
                                preserveTimestamp = preserveTimestamp,
                                preferCaptureTimestamp = preferCaptureTimestamp
                            )
                            copied.add(FileEntryMeta(destRel, written, effectiveMtime))
                            totalBytes += written
                        } catch (t: Throwable) {
                            failed.add("$norm: ${t.message ?: t.javaClass.simpleName}")
                        }
                    }
                    zis.closeEntry()
                }
            }
        }

        return LocalOpResult(
            copiedFiles = copied,
            deletedSourcePaths = emptyList(),
            skippedCount = 0,
            failedMessages = failed,
            totalBytesCopied = totalBytes
        )
    }

    private fun writeStreamDirect(
        input: InputStream,
        destEngine: StorageSafEngine,
        destRel: String,
        isCancelled: () -> Boolean
    ): Long {
        val (outHandle, outCh) = destEngine.openWriteChannel(destRel)
        var written = 0L
        outHandle.use {
            val chunk = ByteArray(128 * 1024)
            while (!isCancelled()) {
                val n = input.read(chunk)
                if (n <= 0) break
                val bb = ByteBuffer.wrap(chunk, 0, n)
                while (bb.hasRemaining()) {
                    outCh.write(bb)
                }
                written += n
            }
            if (isCancelled()) {
                throw java.util.concurrent.CancellationException("ZIP展開がキャンセルされました")
            }
        }
        return written
    }

    private fun applyExtractedTimestamp(
        destEngine: StorageSafEngine,
        destRel: String,
        entryMtime: Long,
        preserveTimestamp: Boolean,
        preferCaptureTimestamp: Boolean
    ): Long {
        if (!preserveTimestamp) return destEngine.getFileLastModified(destRel)
        val captureMs = if (preferCaptureTimestamp) {
            try {
                destEngine.extractMediaCaptureTimeMs(destRel)
            } catch (_: Throwable) {
                null
            }
        } else {
            null
        }
        val desired = when {
            captureMs != null && captureMs > 0L -> captureMs
            entryMtime > 0L -> entryMtime
            else -> 0L
        }
        return if (desired > 0L) {
            destEngine.preserveLastModified(destRel, desired)
        } else {
            destEngine.getFileLastModified(destRel)
        }
    }

    private fun sanitizePath(rawName: String?): String? {
        if (rawName.isNullOrBlank()) return null
        val norm = rawName.replace('\\', '/').trimStart('/')
        if (norm.isEmpty() || norm.contains('\u0000')) return null
        val parts = norm.split('/').filter { it.isNotEmpty() && it != "." }
        if (parts.isEmpty() || parts.any { it == ".." }) return null
        if (parts[0].contains(':')) return null
        return parts.joinToString("/")
    }

    private fun joinRel(prefix: String, tail: String): String {
        val p = prefix.trim('/')
        val t = tail.trim('/')
        return when {
            p.isEmpty() -> t
            t.isEmpty() -> p
            else -> "$p/$t"
        }
    }
}
