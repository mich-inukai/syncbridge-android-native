package com.syncbridge.nativeapp.pipeline

import android.content.Context
import android.os.StatFs
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.io.FileOutputStream
import java.io.RandomAccessFile
import java.nio.channels.FileChannel
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

enum class StagedEntryStatus(val wireValue: String) {
    STAGED("staged"),
    COMMITTED("committed"),
    VERIFIED("verified"),
    FAILED("failed");

    companion object {
        fun fromWire(value: String?): StagedEntryStatus = when (value) {
            "committed" -> COMMITTED
            "verified" -> VERIFIED
            "failed" -> FAILED
            else -> STAGED
        }
    }
}

data class StagedFileEntry(
    val transferId: String,
    val treeUri: String,
    val relativePath: String,
    val stagedFileName: String,
    val expectedSize: Long,
    val lastModified: Long,
    val expectedHash: String,
    @Volatile var status: StagedEntryStatus,
    @Volatile var attempts: Int = 0,
    @Volatile var committedMtime: Long = 0L
)

data class StagingSpaceSnapshot(
    val freeInternalBytes: Long,
    val totalInternalBytes: Long,
    val effectiveQuotaBytes: Long,
    val usedStagedBytes: Long
)

data class StagingStatusSnapshot(
    val active: Boolean,
    val phase: String, // "idle" | "committing" | "verifying" | "completed" | "error"
    val totalFiles: Int,
    val committedFiles: Int,
    val verifiedFiles: Int,
    val failedFiles: Int,
    val pendingStagedFiles: Int,
    val usedStagedBytes: Long,
    val effectiveQuotaBytes: Long,
    val freeInternalBytes: Long,
    val commitSpeedBps: Long,
    val activePath: String
)

/**
 * Two-stage internal flash staging engine for slow external SD card destinations.
 *
 * 1. Receiver writes incoming network data straight into fast internal app storage (POSIX UFS)
 *    with inline SHA-256 verification, releasing the sender immediately once all files land safely.
 * 2. A strictly single-threaded background SD commit worker streams staged files sequentially
 *    to the destination StorageSafEngine (deleting each temp file immediately after SD write).
 * 3. Once ALL staged files are committed, a strictly single-threaded post-copy batch SHA-256
 *    verification pass reads back each newly written SD file sequentially with zero read/write
 *    contention, updates the manifest / cache DB, and logs any failures persistently.
 */
class InternalStagingManager(
    private val appContext: Context,
    private val bufferPool: DirectBufferPool,
    private val onStatusChanged: (StagingStatusSnapshot) -> Unit = {},
    private val onFileVerified: (StagedFileEntry, Long, String) -> Unit = { _, _, _ -> },
    private val onFileFailed: (StagedFileEntry, String) -> Unit = { _, _ -> },
    private val onBatchComplete: (transferId: String, treeUri: String, total: Int, verified: Int, failed: Int) -> Unit = { _, _, _, _, _ -> },
    private val onLog: (level: String, message: String) -> Unit = { _, _ -> }
) {
    companion object {
        const val MAX_QUOTA_BYTES = 5L * 1024L * 1024L * 1024L // 5 GB cap
        private const val MIN_RESERVE_BYTES = 1536L * 1024L * 1024L // 1.5 GB minimum reserve
        private const val SAFETY_PAUSE_FREE_FLOOR = 512L * 1024L * 1024L // 512 MB emergency floor
        private const val MAX_COMMIT_ATTEMPTS = 2
        private const val JOURNAL_FILENAME = "sync-staging-journal.json"
        private const val STAGING_DIR_NAME = "sync-staging"
    }

    private val stagingRootDir: File = File(appContext.filesDir, STAGING_DIR_NAME).apply { mkdirs() }
    private val journalFile: File = File(appContext.filesDir, JOURNAL_FILENAME)
    private val journalLock = Any()
    private val workerLock = Object()

    private val entriesByKey = ConcurrentHashMap<String, StagedFileEntry>()
    private val commitQueue = ConcurrentLinkedQueue<StagedFileEntry>()
    private val sealedTransfers = ConcurrentHashMap.newKeySet<String>()
    private val activeStagedBytes = AtomicLong(0L)
    private val inProgressStaging = AtomicBoolean(false)
    private val workerRunning = AtomicBoolean(false)
    private val cancelled = AtomicBoolean(false)
    private val shutDown = AtomicBoolean(false)

    @Volatile private var activeEngine: StorageSafEngine? = null
    @Volatile private var activeTransferId: String = ""
    @Volatile private var activeTreeUri: String = ""
    @Volatile private var commitPhase: String = "idle"
    @Volatile private var activePath: String = ""
    @Volatile private var commitSpeedBps: Long = 0L
    @Volatile private var lastJournalFlushMs: Long = 0L
    @Volatile private var dirtyJournalCount: Int = 0
    @Volatile private var lastFreeCheckMs: Long = 0L
    @Volatile private var cachedSpace: StagingSpaceSnapshot = StagingSpaceSnapshot(0L, 0L, 0L, 0L)
    @Volatile private var workerThread: Thread? = null

    private val totalCount = AtomicInteger(0)
    private val committedCount = AtomicInteger(0)
    private val verifiedCount = AtomicInteger(0)
    private val failedCount = AtomicInteger(0)
    private val pendingStagedCount = AtomicInteger(0)

    private fun entryKey(transferId: String, relativePath: String): String = "$transferId|$relativePath"

    private fun transferDir(transferId: String): File {
        val safeTid = transferId.replace(Regex("[^A-Za-z0-9._-]"), "_").ifBlank { "default" }
        return File(stagingRootDir, safeTid).apply { mkdirs() }
    }

    private fun safeStagedFileName(relativePath: String): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(relativePath.toByteArray(Charsets.UTF_8))
        val hex = StorageSafEngine.bytesToHex(digest).take(24)
        val dot = relativePath.lastIndexOf('.')
        val ext = if (dot >= 0 && relativePath.length - dot <= 10) {
            relativePath.substring(dot).replace(Regex("[^A-Za-z0-9.]"), "")
        } else {
            ""
        }
        return "$hex$ext.stg"
    }

    fun getSpaceSnapshot(forceRefresh: Boolean = false): StagingSpaceSnapshot {
        val now = System.currentTimeMillis()
        if (!forceRefresh && now - lastFreeCheckMs < 1500L && cachedSpace.totalInternalBytes > 0L) {
            return cachedSpace.copy(usedStagedBytes = activeStagedBytes.get().coerceAtLeast(0L))
        }
        return try {
            val stat = StatFs(appContext.filesDir.absolutePath)
            val freeBytes = stat.availableBytes.coerceAtLeast(0L)
            val totalBytes = stat.totalBytes.coerceAtLeast(0L)
            val reserve = maxOf(MIN_RESERVE_BYTES, (totalBytes * 15L) / 100L)
            val quota = (freeBytes - reserve).coerceIn(0L, MAX_QUOTA_BYTES)
            val snap = StagingSpaceSnapshot(
                freeInternalBytes = freeBytes,
                totalInternalBytes = totalBytes,
                effectiveQuotaBytes = quota,
                usedStagedBytes = activeStagedBytes.get().coerceAtLeast(0L)
            )
            cachedSpace = snap
            lastFreeCheckMs = now
            snap
        } catch (_: Throwable) {
            cachedSpace.copy(usedStagedBytes = activeStagedBytes.get().coerceAtLeast(0L))
        }
    }

    fun isStagingActive(): Boolean = inProgressStaging.get()

    fun hasPendingWork(): Boolean {
        return pendingStagedCount.get() > 0 ||
            workerRunning.get() ||
            commitPhase == "committing" ||
            commitPhase == "verifying"
    }

    fun beginTransfer(transferId: String, treeUri: String, safEngine: StorageSafEngine): Boolean {
        val space = getSpaceSnapshot(forceRefresh = true)
        if (space.effectiveQuotaBytes < 64L * 1024L * 1024L) {
            onLog("warn", "内蔵ストレージ空き容量が不足しているため、この転送は直接書込モードへ切り替えます (空き=${space.freeInternalBytes / (1024L * 1024L)}MB)")
            inProgressStaging.set(false)
            return false
        }
        cancelled.set(false)
        activeEngine = safEngine
        activeTransferId = transferId
        activeTreeUri = treeUri
        inProgressStaging.set(true)
        sealedTransfers.remove(transferId)
        commitPhase = "committing"
        activePath = ""
        commitSpeedBps = 0L
        recomputeCounters()
        emitStatus()
        onLog(
            "info",
            "2段ステージング有効: 内蔵メモリへ高速受信し裏でSD書込します (実効上限=${space.effectiveQuotaBytes / (1024L * 1024L)}MB / 空き=${space.freeInternalBytes / (1024L * 1024L)}MB)"
        )
        return true
    }

    fun endStagingSessionForDirectMode() {
        inProgressStaging.set(false)
    }

    fun canStageSingleFile(expectedSize: Long): Boolean {
        if (!inProgressStaging.get()) return false
        val space = getSpaceSnapshot()
        if (space.effectiveQuotaBytes <= 0L) return false
        return expectedSize <= space.effectiveQuotaBytes
    }

    fun isQuotaExceeded(): Boolean {
        if (!inProgressStaging.get()) return false
        val space = getSpaceSnapshot()
        val used = activeStagedBytes.get()
        if (space.effectiveQuotaBytes <= 0L) return true
        if (space.freeInternalBytes < SAFETY_PAUSE_FREE_FLOOR) return true
        return used >= space.effectiveQuotaBytes
    }

    fun shouldResumeAfterQuota(): Boolean {
        if (!inProgressStaging.get()) return true
        val space = getSpaceSnapshot()
        if (space.freeInternalBytes < SAFETY_PAUSE_FREE_FLOOR + 256L * 1024L * 1024L) return false
        return activeStagedBytes.get() <= (space.effectiveQuotaBytes * 70L) / 100L
    }

    fun openStagingWriteChannel(transferId: String, relativePath: String): Triple<File, AutoCloseable, FileChannel> {
        val target = File(transferDir(transferId), safeStagedFileName(relativePath))
        val raf = RandomAccessFile(target, "rw")
        val ch = raf.channel
        ch.truncate(0L)
        val handle = AutoCloseable {
            try {
                ch.close()
            } finally {
                raf.close()
            }
        }
        return Triple(target, handle, ch)
    }

    fun deleteTempFileQuietly(file: File?) {
        if (file != null) {
            try {
                if (file.exists()) file.delete()
            } catch (_: Throwable) {
            }
        }
    }

    fun markStaged(
        transferId: String,
        relativePath: String,
        stagedFile: File,
        expectedSize: Long,
        lastModified: Long,
        verifiedHash: String
    ) {
        val tree = activeTreeUri
        val entry = StagedFileEntry(
            transferId = transferId,
            treeUri = tree,
            relativePath = relativePath,
            stagedFileName = stagedFile.name,
            expectedSize = expectedSize,
            lastModified = lastModified,
            expectedHash = verifiedHash,
            status = StagedEntryStatus.STAGED
        )
        val k = entryKey(transferId, relativePath)
        val prev = entriesByKey.put(k, entry)
        if (prev == null || prev.status != StagedEntryStatus.STAGED) {
            pendingStagedCount.incrementAndGet()
            totalCount.incrementAndGet()
        }
        if (prev != null && prev.status == StagedEntryStatus.STAGED && prev.stagedFileName != entry.stagedFileName) {
            val oldFile = File(transferDir(prev.transferId), prev.stagedFileName)
            val oldLen = if (oldFile.exists()) oldFile.length() else 0L
            deleteTempFileQuietly(oldFile)
            activeStagedBytes.addAndGet(-oldLen)
        }
        val fileLen = if (stagedFile.exists()) stagedFile.length() else expectedSize.coerceAtLeast(0L)
        activeStagedBytes.addAndGet(fileLen)
        commitQueue.offer(entry)
        markJournalDirty(force = false)
        ensureWorkerStarted()
    }

    /**
     * Registers a file that bypassed staging (e.g., larger than the 5GB quota) so it still
     * gets included in the single sequential post-copy batch SHA-256 verification pass.
     */
    fun markDirectCommitted(
        transferId: String,
        relativePath: String,
        expectedSize: Long,
        lastModified: Long,
        expectedHash: String
    ) {
        val entry = StagedFileEntry(
            transferId = transferId,
            treeUri = activeTreeUri,
            relativePath = relativePath,
            stagedFileName = "",
            expectedSize = expectedSize,
            lastModified = lastModified,
            expectedHash = expectedHash,
            status = StagedEntryStatus.COMMITTED,
            committedMtime = lastModified
        )
        entriesByKey[entryKey(transferId, relativePath)] = entry
        totalCount.incrementAndGet()
        committedCount.incrementAndGet()
        markJournalDirty(force = false)
    }

    fun sealTransfer(transferId: String) {
        sealedTransfers.add(transferId)
        inProgressStaging.set(false)
        markJournalDirty(force = true)
        val hasItems = entriesByKey.values.any { it.transferId == transferId }
        if (hasItems) {
            ensureWorkerStarted()
            synchronized(workerLock) {
                workerLock.notifyAll()
            }
        }
    }

    fun resumeIfPending(safEngine: StorageSafEngine, treeUri: String): Int {
        if (shutDown.get()) return 0
        loadJournalFromDisk()
        val matching = entriesByKey.values.filter {
            it.treeUri == treeUri && (it.status == StagedEntryStatus.STAGED || it.status == StagedEntryStatus.COMMITTED)
        }
        if (matching.isEmpty()) return 0

        cancelled.set(false)
        activeEngine = safEngine
        activeTreeUri = treeUri
        val latestTid = matching.last().transferId
        activeTransferId = latestTid
        var restoredBytes = 0L
        commitQueue.clear()
        for (e in matching) {
            if (e.status == StagedEntryStatus.STAGED) {
                val f = File(transferDir(e.transferId), e.stagedFileName)
                if (f.exists()) {
                    restoredBytes += f.length()
                    commitQueue.offer(e)
                } else {
                    e.status = StagedEntryStatus.FAILED
                    onFileFailed(e, "再起動時に内蔵一時ファイルが見つかりませんでした")
                }
            }
            sealedTransfers.add(e.transferId)
        }
        activeStagedBytes.set(restoredBytes)
        recomputeCounters()
        if (pendingStagedCount.get() > 0 || entriesByKey.values.any { it.treeUri == treeUri && it.status == StagedEntryStatus.COMMITTED }) {
            commitPhase = if (pendingStagedCount.get() > 0) "committing" else "verifying"
            onLog("warn", "前回の未完了SD保存キューを検出しました（${matching.size}件）— バックグラウンドで再開します")
            ensureWorkerStarted()
            emitStatus()
            return matching.size
        }
        markJournalDirty(force = true)
        return 0
    }

    fun getStatusSnapshot(): StagingStatusSnapshot {
        val space = getSpaceSnapshot()
        return StagingStatusSnapshot(
            active = inProgressStaging.get() || hasPendingWork(),
            phase = commitPhase,
            totalFiles = totalCount.get(),
            committedFiles = committedCount.get(),
            verifiedFiles = verifiedCount.get(),
            failedFiles = failedCount.get(),
            pendingStagedFiles = pendingStagedCount.get(),
            usedStagedBytes = activeStagedBytes.get().coerceAtLeast(0L),
            effectiveQuotaBytes = space.effectiveQuotaBytes,
            freeInternalBytes = space.freeInternalBytes,
            commitSpeedBps = commitSpeedBps,
            activePath = activePath
        )
    }

    fun cancelAndCleanup() {
        cancelled.set(true)
        inProgressStaging.set(false)
        synchronized(workerLock) {
            workerLock.notifyAll()
        }
        commitQueue.clear()
        for (e in entriesByKey.values) {
            if (e.stagedFileName.isNotEmpty()) {
                deleteTempFileQuietly(File(transferDir(e.transferId), e.stagedFileName))
            }
        }
        entriesByKey.clear()
        sealedTransfers.clear()
        activeStagedBytes.set(0L)
        commitPhase = "idle"
        activePath = ""
        commitSpeedBps = 0L
        recomputeCounters()
        deleteStagingTreeQuietly()
        flushJournalNow()
        emitStatus()
    }

    fun shutdown() {
        shutDown.set(true)
        cancelled.set(true)
        synchronized(workerLock) {
            workerLock.notifyAll()
        }
        workerThread?.interrupt()
        flushJournalNow()
    }

    private fun ensureWorkerStarted() {
        if (!workerRunning.compareAndSet(false, true)) return
        val t = Thread({ runCommitAndVerifyLoop() }, "SyncBridge-SdCommit").apply {
            isDaemon = true
            priority = Thread.NORM_PRIORITY - 1
        }
        workerThread = t
        t.start()
    }

    private fun runCommitAndVerifyLoop() {
        var winStart = System.currentTimeMillis()
        var winBytes = 0L
        try {
            while (!shutDown.get() && !cancelled.get()) {
                val engine = activeEngine
                if (engine == null) {
                    Thread.sleep(150L)
                    continue
                }

                val entry = commitQueue.poll()
                if (entry != null) {
                    if (entry.status != StagedEntryStatus.STAGED) continue
                    val stagedFile = File(transferDir(entry.transferId), entry.stagedFileName)
                    if (!stagedFile.exists()) {
                        entry.status = StagedEntryStatus.FAILED
                        pendingStagedCount.updateAndGet { (it - 1).coerceAtLeast(0) }
                        failedCount.incrementAndGet()
                        onFileFailed(entry, "内蔵一時ファイルが見つかりません")
                        markJournalDirty(force = false)
                        continue
                    }

                    commitPhase = "committing"
                    activePath = entry.relativePath
                    val stagedLen = stagedFile.length()
                    var ok = false
                    var lastErr = ""
                    while (!ok && entry.attempts < MAX_COMMIT_ATTEMPTS && !cancelled.get() && !shutDown.get()) {
                        entry.attempts++
                        try {
                            val (_, effectiveMtime) = engine.writeFromLocalFile(
                                relativePath = entry.relativePath,
                                sourceFile = stagedFile,
                                pool = bufferPool,
                                lastModifiedMs = entry.lastModified,
                                onBytes = { delta ->
                                    winBytes += delta
                                    val now = System.currentTimeMillis()
                                    val elapsed = (now - winStart).coerceAtLeast(150L)
                                    if (elapsed >= 1000L) {
                                        commitSpeedBps = (winBytes * 1000L) / elapsed
                                        winStart = now
                                        winBytes = 0L
                                        emitStatus()
                                    }
                                },
                                isCancelled = { cancelled.get() || shutDown.get() }
                            )
                            entry.committedMtime = effectiveMtime
                            entry.status = StagedEntryStatus.COMMITTED
                            ok = true
                        } catch (t: Throwable) {
                            lastErr = "${t.javaClass.simpleName}: ${t.message ?: "unknown"}"
                            if (!cancelled.get() && !shutDown.get() && entry.attempts < MAX_COMMIT_ATTEMPTS) {
                                try {
                                    Thread.sleep(250L)
                                } catch (_: InterruptedException) {
                                }
                            }
                        }
                    }

                    if (ok) {
                        deleteTempFileQuietly(stagedFile)
                        activeStagedBytes.updateAndGet { (it - stagedLen).coerceAtLeast(0L) }
                        pendingStagedCount.updateAndGet { (it - 1).coerceAtLeast(0) }
                        committedCount.incrementAndGet()
                    } else if (!cancelled.get() && !shutDown.get()) {
                        deleteTempFileQuietly(stagedFile)
                        activeStagedBytes.updateAndGet { (it - stagedLen).coerceAtLeast(0L) }
                        pendingStagedCount.updateAndGet { (it - 1).coerceAtLeast(0) }
                        entry.status = StagedEntryStatus.FAILED
                        failedCount.incrementAndGet()
                        onFileFailed(entry, "SD書込失敗 ($lastErr)")
                    }
                    markJournalDirty(force = false)
                    emitStatus()
                    continue
                }

                // Check if any sealed transfer has finished committing all STAGED items
                val readyTid = sealedTransfers.firstOrNull { tid ->
                    entriesByKey.values.none { it.transferId == tid && it.status == StagedEntryStatus.STAGED }
                }
                if (readyTid != null) {
                    val toVerify = entriesByKey.values
                        .filter { it.transferId == readyTid && it.status == StagedEntryStatus.COMMITTED }
                        .sortedBy { it.relativePath }
                    val transferTotal = entriesByKey.values.count { it.transferId == readyTid }
                    val transferTree = entriesByKey.values.firstOrNull { it.transferId == readyTid }?.treeUri ?: activeTreeUri

                    if (toVerify.isNotEmpty()) {
                        commitPhase = "verifying"
                        commitSpeedBps = 0L
                        onLog("info", "SDカード書込完了 — 全件一括SHA-256検証を逐次開始します (${toVerify.size}件)")
                        emitStatus()

                        for (ve in toVerify) {
                            if (cancelled.get() || shutDown.get()) break
                            activePath = ve.relativePath
                            try {
                                val (actualSize, actualHash) = engine.computeSha256Direct(
                                    relativePath = ve.relativePath,
                                    pool = bufferPool,
                                    expectedSizeHint = ve.expectedSize,
                                    isCancelled = { cancelled.get() || shutDown.get() }
                                )
                                val sizeOk = actualSize == ve.expectedSize
                                val hashOk = ve.expectedHash.isEmpty() || actualHash == ve.expectedHash
                                if (sizeOk && hashOk) {
                                    ve.status = StagedEntryStatus.VERIFIED
                                    verifiedCount.incrementAndGet()
                                    val mtime = ve.committedMtime.takeIf { it > 0L } ?: ve.lastModified
                                    onFileVerified(ve, mtime, actualHash)
                                } else {
                                    try {
                                        engine.deleteRelativeFile(ve.relativePath)
                                    } catch (_: Throwable) {
                                    }
                                    ve.status = StagedEntryStatus.FAILED
                                    failedCount.incrementAndGet()
                                    onFileFailed(ve, "一括SHA検証不一致 (size=$actualSize/${ve.expectedSize})")
                                }
                            } catch (t: Throwable) {
                                ve.status = StagedEntryStatus.FAILED
                                failedCount.incrementAndGet()
                                onFileFailed(ve, "一括SHA検証例外 (${t.javaClass.simpleName}: ${t.message ?: "unknown"})")
                            }
                            markJournalDirty(force = false)
                            if ((verifiedCount.get() + failedCount.get()) % 8 == 0) {
                                emitStatus()
                            }
                        }
                    }

                    if (!cancelled.get() && !shutDown.get()) {
                        val tVerified = entriesByKey.values.count { it.transferId == readyTid && it.status == StagedEntryStatus.VERIFIED }
                        val tFailed = entriesByKey.values.count { it.transferId == readyTid && it.status == StagedEntryStatus.FAILED }
                        sealedTransfers.remove(readyTid)
                        entriesByKey.entries.removeIf { it.value.transferId == readyTid }
                        deleteDirRecursivelyQuietly(File(stagingRootDir, readyTid.replace(Regex("[^A-Za-z0-9._-]"), "_")))
                        recomputeCounters()
                        commitPhase = if (tFailed == 0) "completed" else "error"
                        activePath = ""
                        commitSpeedBps = 0L
                        flushJournalNow()
                        onBatchComplete(readyTid, transferTree, transferTotal, tVerified, tFailed)
                        emitStatus()
                    }
                    continue
                }

                // If nothing is staged and nothing is in active transfer, exit worker cleanly
                if (!inProgressStaging.get() && sealedTransfers.isEmpty() && commitQueue.isEmpty()) {
                    break
                }

                synchronized(workerLock) {
                    try {
                        workerLock.wait(120L)
                    } catch (_: InterruptedException) {
                    }
                }
            }
        } finally {
            workerRunning.set(false)
            if (commitQueue.isNotEmpty() || (sealedTransfers.isNotEmpty() && !cancelled.get() && !shutDown.get())) {
                ensureWorkerStarted()
            } else {
                flushJournalNow()
                emitStatus()
            }
        }
    }

    private fun recomputeCounters() {
        var total = 0
        var staged = 0
        var committed = 0
        var verified = 0
        var failed = 0
        for (e in entriesByKey.values) {
            total++
            when (e.status) {
                StagedEntryStatus.STAGED -> staged++
                StagedEntryStatus.COMMITTED -> committed++
                StagedEntryStatus.VERIFIED -> {
                    committed++
                    verified++
                }
                StagedEntryStatus.FAILED -> failed++
            }
        }
        totalCount.set(total)
        pendingStagedCount.set(staged)
        committedCount.set(committed)
        verifiedCount.set(verified)
        failedCount.set(failed)
    }

    private fun markJournalDirty(force: Boolean) {
        val now = System.currentTimeMillis()
        dirtyJournalCount++
        if (force || dirtyJournalCount >= 25 || now - lastJournalFlushMs >= 400L) {
            flushJournalNow()
        }
    }

    private fun flushJournalNow() {
        synchronized(journalLock) {
            dirtyJournalCount = 0
            lastJournalFlushMs = System.currentTimeMillis()
            try {
                if (entriesByKey.isEmpty()) {
                    if (journalFile.exists()) journalFile.delete()
                    return
                }
                val arr = JSONArray()
                for (e in entriesByKey.values) {
                    arr.put(JSONObject().apply {
                        put("transferId", e.transferId)
                        put("treeUri", e.treeUri)
                        put("relativePath", e.relativePath)
                        put("stagedFileName", e.stagedFileName)
                        put("expectedSize", e.expectedSize)
                        put("lastModified", e.lastModified)
                        put("expectedHash", e.expectedHash)
                        put("status", e.status.wireValue)
                        put("attempts", e.attempts)
                        put("committedMtime", e.committedMtime)
                    })
                }
                val tmp = File(appContext.filesDir, "$JOURNAL_FILENAME.tmp")
                FileOutputStream(tmp).use { fos ->
                    fos.write(arr.toString().toByteArray(Charsets.UTF_8))
                }
                if (!tmp.renameTo(journalFile)) {
                    journalFile.writeText(arr.toString(), Charsets.UTF_8)
                    tmp.delete()
                }
            } catch (_: Throwable) {
            }
        }
    }

    private fun loadJournalFromDisk() {
        synchronized(journalLock) {
            if (!journalFile.exists()) return
            try {
                val raw = journalFile.readText(Charsets.UTF_8)
                val arr = JSONArray(raw)
                entriesByKey.clear()
                for (i in 0 until arr.length()) {
                    val o = arr.optJSONObject(i) ?: continue
                    val e = StagedFileEntry(
                        transferId = o.optString("transferId"),
                        treeUri = o.optString("treeUri"),
                        relativePath = o.optString("relativePath"),
                        stagedFileName = o.optString("stagedFileName"),
                        expectedSize = o.optLong("expectedSize", 0L),
                        lastModified = o.optLong("lastModified", 0L),
                        expectedHash = o.optString("expectedHash", ""),
                        status = StagedEntryStatus.fromWire(o.optString("status", "staged")),
                        attempts = o.optInt("attempts", 0),
                        committedMtime = o.optLong("committedMtime", 0L)
                    )
                    if (e.transferId.isNotEmpty() && e.relativePath.isNotEmpty()) {
                        entriesByKey[entryKey(e.transferId, e.relativePath)] = e
                    }
                }
            } catch (_: Throwable) {
            }
        }
    }

    private fun deleteStagingTreeQuietly() {
        try {
            val children = stagingRootDir.listFiles() ?: return
            for (c in children) deleteDirRecursivelyQuietly(c)
        } catch (_: Throwable) {
        }
    }

    private fun deleteDirRecursivelyQuietly(file: File) {
        try {
            if (!file.exists()) return
            if (file.isDirectory) {
                file.listFiles()?.forEach { deleteDirRecursivelyQuietly(it) }
            }
            file.delete()
        } catch (_: Throwable) {
        }
    }

    private fun emitStatus() {
        onStatusChanged(getStatusSnapshot())
    }
}
