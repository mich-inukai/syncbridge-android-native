package com.syncbridge.nativeapp.pipeline

import com.syncbridge.nativeapp.protocol.ChunkHeader
import com.syncbridge.nativeapp.protocol.DecodedChunkFrame
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.SyncBinaryCodec
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import java.io.File
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.security.MessageDigest
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

data class LaneStatusSnapshot(
    val laneIndex: Int,
    val open: Boolean,
    val queueBytes: Long,
    val totalSentBytes: Long,
    val congested: Boolean,
    val bytesPerSec: Long = 0L,
    val capacityBytes: Long = DataLaneManager.HIGH_WATER_PER_LANE
)

interface HostDataLaneBridge {
    fun openLaneCount(): Int
    fun getLaneSnapshots(): List<LaneStatusSnapshot>
    fun sendOnBestLane(payload: ByteArray, preferredLane: Int): Boolean
    fun disconnectLanes()
}

/**
 * 2 shared WebSocket data lanes (/ws-data?sessionId=...&deviceId=...&lane=0..1)
 * dynamically carrying both small batched files and large streamed chunks,
 * with per-lane socket queueSize() congestion tracking and host-bridge support
 * for direct P2P LAN sessions.
 */
class DataLaneManager(
    private val httpClient: OkHttpClient,
    private val onInboundFrame: (Int, ByteArray) -> Unit,
    private val onLog: (String) -> Unit
) {
    companion object {
        const val LANE_COUNT = 2
        const val HIGH_WATER_PER_LANE = 4L * 1024L * 1024L
    }

    private val lanes = arrayOfNulls<WebSocket>(LANE_COUNT)
    private val laneOpen = Array(LANE_COUNT) { AtomicBoolean(false) }
    private val laneSentBytes = Array(LANE_COUNT) { AtomicLong(0L) }
    private val laneWinStartMs = Array(LANE_COUNT) { AtomicLong(System.currentTimeMillis()) }
    private val laneWinBytes = Array(LANE_COUNT) { AtomicLong(0L) }
    private val laneBps = Array(LANE_COUNT) { AtomicLong(0L) }
    private val laneLastSendAtMs = Array(LANE_COUNT) { AtomicLong(0L) }
    private val laneLock = Any()

    @Volatile
    private var hostBridge: HostDataLaneBridge? = null

    fun attachHostLaneBridge(bridge: HostDataLaneBridge) {
        disconnect()
        hostBridge = bridge
    }

    fun connect(baseWsUrl: String, sessionId: String, deviceId: String) {
        disconnect()
        val cleanBase = baseWsUrl.trim().trimEnd('/')
        if (!(cleanBase.startsWith("ws://") || cleanBase.startsWith("wss://")) ||
            cleanBase.endsWith("://") ||
            cleanBase.endsWith(":0") ||
            cleanBase.contains("://:")
        ) {
            onLog("データレーン接続スキップ: 無効なURL ($cleanBase)")
            return
        }
        for (idx in 0 until LANE_COUNT) {
            laneSentBytes[idx].set(0L)
            laneWinBytes[idx].set(0L)
            laneBps[idx].set(0L)
            laneWinStartMs[idx].set(System.currentTimeMillis())
            laneLastSendAtMs[idx].set(0L)
            val url = "$cleanBase/ws-data?sessionId=$sessionId&deviceId=$deviceId&lane=$idx"
            try {
                val req = Request.Builder().url(url).build()
                val ws = httpClient.newWebSocket(req, object : WebSocketListener() {
                    override fun onOpen(webSocket: WebSocket, response: Response) {
                        laneOpen[idx].set(true)
                    }

                    override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                        try {
                            onInboundFrame(idx, bytes.toByteArray())
                        } catch (t: Throwable) {
                            onLog("データレーン #$idx フレーム処理例外: ${t.message ?: t.javaClass.simpleName}")
                        }
                    }

                    override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                        laneOpen[idx].set(false)
                        webSocket.close(1000, null)
                    }

                    override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                        laneOpen[idx].set(false)
                    }

                    override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                        laneOpen[idx].set(false)
                        onLog("データレーン #$idx エラー: ${t.message ?: "unknown"}")
                    }
                })
                synchronized(laneLock) {
                    lanes[idx] = ws
                }
            } catch (t: Throwable) {
                laneOpen[idx].set(false)
                onLog("データレーン #$idx 接続初期化エラー: ${t.message ?: t.javaClass.simpleName}")
            }
        }
    }

    fun disconnect() {
        val bridge = hostBridge
        hostBridge = null
        bridge?.disconnectLanes()
        synchronized(laneLock) {
            for (idx in 0 until LANE_COUNT) {
                laneOpen[idx].set(false)
                lanes[idx]?.close(1000, "disconnect")
                lanes[idx] = null
            }
        }
    }

    fun openLaneCount(): Int {
        val bridge = hostBridge
        if (bridge != null) return bridge.openLaneCount()
        return laneOpen.count { it.get() }
    }

    fun getSnapshots(): List<LaneStatusSnapshot> {
        val bridge = hostBridge
        if (bridge != null) return bridge.getLaneSnapshots()
        val now = System.currentTimeMillis()
        return (0 until LANE_COUNT).map { idx ->
            val ws = lanes[idx]
            val open = ws != null && laneOpen[idx].get()
            val q = if (open) ws!!.queueSize() else 0L
            val lastTx = laneLastSendAtMs[idx].get()
            val bps = if (open && lastTx > 0L && now - lastTx <= 1800L) laneBps[idx].get() else 0L
            LaneStatusSnapshot(
                laneIndex = idx,
                open = open,
                queueBytes = q,
                totalSentBytes = laneSentBytes[idx].get(),
                congested = q >= HIGH_WATER_PER_LANE,
                bytesPerSec = bps,
                capacityBytes = HIGH_WATER_PER_LANE
            )
        }
    }

    private fun recordLaneSent(idx: Int, bytes: Long) {
        if (bytes <= 0L) return
        laneSentBytes[idx].addAndGet(bytes)
        val now = System.currentTimeMillis()
        laneLastSendAtMs[idx].set(now)
        val wb = laneWinBytes[idx].addAndGet(bytes)
        val elapsed = (now - laneWinStartMs[idx].get()).coerceAtLeast(120L)
        laneBps[idx].set((wb * 1000L) / elapsed)
        if (elapsed >= 2000L) {
            laneWinStartMs[idx].set(now)
            laneWinBytes[idx].set(0L)
        }
    }

    fun sendOnBestLane(payload: ByteArray, preferredLane: Int): Boolean {
        val bridge = hostBridge
        if (bridge != null) {
            return bridge.sendOnBestLane(payload, preferredLane)
        }
        val ordered = IntArray(LANE_COUNT) { (preferredLane + it) % LANE_COUNT }
        for (idx in ordered) {
            val ws = lanes[idx]
            if (ws != null && laneOpen[idx].get() && ws.queueSize() < HIGH_WATER_PER_LANE) {
                if (ws.send(payload.toByteString(0, payload.size))) {
                    recordLaneSent(idx, payload.size.toLong())
                    return true
                }
            }
        }
        var bestIdx = -1
        var bestWs: WebSocket? = null
        var lowestQ = Long.MAX_VALUE
        for (idx in 0 until LANE_COUNT) {
            val ws = lanes[idx]
            if (ws != null && laneOpen[idx].get()) {
                val q = ws.queueSize()
                if (q < lowestQ) {
                    lowestQ = q
                    bestWs = ws
                    bestIdx = idx
                }
            }
        }
        if (bestWs != null && bestIdx >= 0 && lowestQ < HIGH_WATER_PER_LANE * 3) {
            if (bestWs.send(payload.toByteString(0, payload.size))) {
                recordLaneSent(bestIdx, payload.size.toLong())
                return true
            }
        }
        return false
    }
}

data class WrittenFileInfo(
    val transferId: String,
    val relativePath: String,
    val destSize: Long,
    val destLastModified: Long,
    val sourceHash: String?
)

data class ReceiverStallSnapshot(
    val bufferedBytes: Long,
    val stage1Files: Int,
    val stage2Jobs: Int,
    val paused: Boolean,
    val inFlightSha: Int,
    val idleMs: Long,
    val activeStreamKey: String?,
    val heapPct: Int
)

data class SenderStallSnapshot(
    val remotePaused: Boolean,
    val pausedForMs: Long,
    val idleSinceProgressMs: Long,
    val idleSinceAckMs: Long,
    val queuedReadBytes: Long,
    val pendingFileCount: Int,
    val activeReadingCount: Int,
    val unresolvedCount: Int,
    val readerFinished: Boolean,
    val sampleUnresolvedPaths: List<String>
)

/**
 * Receiver Producer-Consumer Pipeline:
 * - Producer (2 shared network lane threads -> Stage 1 lock): reorders chunks per file and coalesces
 *   into DirectByteBuffers (128MB cap, 96MB/48MB pause/resume + unconditional deadlock-breaker).
 * - Consumer (strictly 1 single dedicated storage I/O thread): sequentially writes coalesced
 *   DirectByteBuffers via StorageSafEngine.FileChannel, closes handle immediately, and dispatches
 *   post-write SHA-256 verification onto an independent RX SHA thread (SyncBridge-ShaRx) while the
 *   OS page cache is still hot. On hash mismatch, immediately deletes the corrupted file before
 *   notifying the sender to retransmit.
 */
class ReceiverWritePipeline(
    private val safEngine: StorageSafEngine,
    private val bufferPool: DirectBufferPool,
    private val stagingManager: InternalStagingManager? = null,
    private val preserveTimestampProvider: () -> Boolean = { true },
    private val preferCaptureTimestampProvider: () -> Boolean = { true },
    private val onFlowControl: (usedBytes: Long, capacityBytes: Long, paused: Boolean) -> Unit,
    private val onFilesWrittenBatch: (List<WrittenFileInfo>) -> Unit,
    private val onHashMismatch: (transferId: String, relativePath: String, expectedHash: String, actualHash: String) -> Unit,
    private val onProgressBytes: (bytesDelta: Long, writeSpeedBps: Long, totalWritten: Long, activePath: String) -> Unit,
    private val onError: (String, String) -> Unit
) {
    companion object {
        const val WRITE_BUFFER_CAPACITY_BYTES = 64L * 1024L * 1024L
        const val WRITE_PAUSE_THRESHOLD_BYTES = 44L * 1024L * 1024L
        const val WRITE_RESUME_THRESHOLD_BYTES = 20L * 1024L * 1024L
        const val WRITE_HARD_SAFETY_CAP_BYTES = 80L * 1024L * 1024L
        const val WRITE_PAUSE_MAX_FILES = 768
        const val WRITE_RESUME_MAX_FILES = 256
        const val STAGE2_MAX_QUEUED_BYTES = 24L * 1024L * 1024L
        const val STAGE2_MAX_QUEUED_JOBS = 96
        const val MAX_IN_FLIGHT_HOT_VERIFIES = 16
        const val SINGLE_SHOT_LIMIT = 16 * 1024 * 1024
        const val STREAM_BLOCK_BYTES = 16 * 1024 * 1024
    }

    private class IncomingFile(
        val fileKey: String,
        val transferId: String,
        val relativePath: String,
        val totalSize: Long,
        val totalChunks: Int,
        val lastModified: Long,
        var sourceHash: String?,
        var lastChunkAtMs: Long = System.currentTimeMillis()
    ) {
        val chunks = HashMap<Int, PooledDirectBuffer>()
        var nextChunkToCoalesce = 0
        var bufferedBytes = 0L
        var streamOpened = false
    }

    private sealed class WriteJob(val bytes: Long) {
        class CompleteFile(
            val transferId: String,
            val relativePath: String,
            val lastModified: Long,
            val sourceHash: String?,
            val totalBytes: Long,
            val buffer: PooledDirectBuffer
        ) : WriteJob(totalBytes)

        class StreamStart(
            val fileKey: String,
            val transferId: String,
            val relativePath: String,
            val totalSize: Long
        ) : WriteJob(0L)

        class StreamBlock(
            val fileKey: String,
            val transferId: String,
            val relativePath: String,
            val lastModified: Long,
            val blockBytes: Long,
            val totalFileSize: Long,
            val isLast: Boolean,
            val sourceHash: String?,
            val buffer: PooledDirectBuffer
        ) : WriteJob(blockBytes)
    }

    private val stage1Lock = Any()
    private val incomingFiles = LinkedHashMap<String, IncomingFile>()
    private var activeStreamingKey: String? = null
    private val stage1BufferedBytes = AtomicLong(0L)
    private val stage2InFlightBytes = AtomicLong(0L)
    private val stage2JobCount = AtomicInteger(0)
    private val writePaused = AtomicBoolean(false)
    private val writerWaitingForStreamChunk = AtomicBoolean(false)

    private val stage2Queue = LinkedBlockingQueue<WriteJob>()
    private val writerExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-SingleWriter").apply { isDaemon = true }
    }
    private val shaRxExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-ShaRx").apply { isDaemon = true }
    }
    private val running = AtomicBoolean(true)
    private val shutDown = AtomicBoolean(false)
    private val rxGeneration = AtomicLong(0L)
    private val inFlightVerifications = AtomicInteger(0)
    private val verifyWaitLock = Object()
    private val verifiedWrittenHashes = ConcurrentHashMap<String, Pair<Long, String>>()
    private val totalWrittenBytes = AtomicLong(0L)
    private val windowStartMs = AtomicLong(System.currentTimeMillis())
    private val windowBytes = AtomicLong(0L)
    private val lastProgressEmitMs = AtomicLong(0L)
    private val pendingProgressDelta = AtomicLong(0L)
    private val pendingBatchLock = Any()
    private val pendingWrittenBatch = ArrayList<WrittenFileInfo>(32)
    private var lastWrittenBatchFlushMs = 0L
    private var lastFlowEmitMs = 0L
    private var lastIdleFlowRetryMs = 0L
    private val failedStreamKeys = ConcurrentHashMap.newKeySet<String>()
    private val lastActivityAtMs = AtomicLong(System.currentTimeMillis())

    @Volatile
    private var activeTransferId: String = ""

    init {
        writerExecutor.execute { runWriterLoop() }
    }

    fun startTransfer(transferId: String) {
        bufferPool.prewarm(1024 * 1024, 8)
        reset(transferId)
    }

    fun getBufferedBytes(): Long = stage1BufferedBytes.get() + stage2InFlightBytes.get()

    fun isWritePaused(): Boolean = writePaused.get()

    fun getStallSnapshot(): ReceiverStallSnapshot {
        val now = System.currentTimeMillis()
        val rt = Runtime.getRuntime()
        val maxHeap = rt.maxMemory()
        val heapPct = if (maxHeap > 0L && maxHeap != Long.MAX_VALUE) {
            (((rt.totalMemory() - rt.freeMemory()) * 100L) / maxHeap).toInt().coerceIn(0, 100)
        } else 0
        val stage1Count: Int
        val streamKey: String?
        synchronized(stage1Lock) {
            stage1Count = incomingFiles.size
            streamKey = activeStreamingKey
        }
        return ReceiverStallSnapshot(
            bufferedBytes = stage1BufferedBytes.get() + stage2InFlightBytes.get(),
            stage1Files = stage1Count,
            stage2Jobs = stage2JobCount.get(),
            paused = writePaused.get(),
            inFlightSha = inFlightVerifications.get(),
            idleMs = (now - lastActivityAtMs.get()).coerceAtLeast(0L),
            activeStreamKey = streamKey,
            heapPct = heapPct
        )
    }

    fun forceRefreshFlowControlAndTrim(): Boolean {
        bufferPool.trimIdle(4L * 1024L * 1024L)
        if (isHeapPressureHigh(0.82)) {
            System.gc()
        }
        val wasPaused = writePaused.get()
        synchronized(stage1Lock) {
            pumpStage1ToStage2Locked()
        }
        emitFlowControl(force = true)
        return wasPaused && !writePaused.get()
    }

    fun evictStalledIncomingFiles(olderThanMs: Long = 15_000L): List<String> {
        val now = System.currentTimeMillis()
        val evicted = ArrayList<IncomingFile>()
        synchronized(stage1Lock) {
            val iter = incomingFiles.entries.iterator()
            while (iter.hasNext()) {
                val (key, entry) = iter.next()
                if (now - entry.lastChunkAtMs >= olderThanMs) {
                    for (buf in entry.chunks.values) buf.release()
                    entry.chunks.clear()
                    stage1BufferedBytes.addAndGet(-entry.bufferedBytes)
                    entry.bufferedBytes = 0L
                    if (activeStreamingKey == key) {
                        activeStreamingKey = null
                        writerWaitingForStreamChunk.set(false)
                    }
                    evicted.add(entry)
                    iter.remove()
                }
            }
            if (evicted.isNotEmpty()) {
                pumpStage1ToStage2Locked()
            }
        }
        if (evicted.isNotEmpty()) {
            lastActivityAtMs.set(now)
            emitFlowControl(force = true)
            for (entry in evicted) {
                if (entry.streamOpened) {
                    try {
                        safEngine.deleteRelativeFile(entry.relativePath)
                    } catch (_: Throwable) {
                    }
                }
                onHashMismatch(entry.transferId, entry.relativePath, entry.sourceHash ?: "", "")
            }
        }
        return evicted.map { it.relativePath }
    }

    fun consumeVerifiedHash(relativePath: String): Pair<Long, String>? =
        verifiedWrittenHashes.remove(relativePath)

    fun forgetVerifiedHashes(paths: Collection<String>) {
        for (p in paths) {
            verifiedWrittenHashes.remove(p)
        }
    }

    private fun isHeapPressureHigh(thresholdRatio: Double = 0.80): Boolean {
        val rt = Runtime.getRuntime()
        val maxHeap = rt.maxMemory()
        if (maxHeap <= 0L || maxHeap == Long.MAX_VALUE) return false
        val usedHeap = rt.totalMemory() - rt.freeMemory()
        return usedHeap.toDouble() / maxHeap.toDouble() >= thresholdRatio
    }

    private fun heapStatsLabel(): String {
        val rt = Runtime.getRuntime()
        val usedMb = (rt.totalMemory() - rt.freeMemory()) / (1024L * 1024L)
        val maxMb = rt.maxMemory() / (1024L * 1024L)
        return "${usedMb}MB/${maxMb}MB"
    }

    fun awaitHotVerifications(timeoutMs: Long = 120_000L): Boolean {
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline && running.get() && !shutDown.get()) {
            val pendingWrite = stage1BufferedBytes.get() > 0L || stage2InFlightBytes.get() > 0L || !stage2Queue.isEmpty()
            val pendingSha = inFlightVerifications.get() > 0
            if (!pendingWrite && !pendingSha) {
                flushPendingWrittenBatch()
                return true
            }
            synchronized(verifyWaitLock) {
                try {
                    verifyWaitLock.wait(25L)
                } catch (_: InterruptedException) {
                    return false
                }
            }
        }
        flushPendingWrittenBatch()
        return inFlightVerifications.get() == 0
    }

    fun reset(newTransferId: String = "", emitFlow: Boolean = true) {
        rxGeneration.incrementAndGet()
        activeTransferId = newTransferId
        synchronized(stage1Lock) {
            for (entry in incomingFiles.values) {
                for (buf in entry.chunks.values) buf.release()
                entry.chunks.clear()
            }
            incomingFiles.clear()
            activeStreamingKey = null
            stage1BufferedBytes.set(0L)
            writePaused.set(false)
        }
        val drained = ArrayList<WriteJob>()
        stage2Queue.drainTo(drained)
        for (job in drained) {
            when (job) {
                is WriteJob.CompleteFile -> job.buffer.release()
                is WriteJob.StreamBlock -> job.buffer.release()
                is WriteJob.StreamStart -> Unit
            }
        }
        synchronized(pendingBatchLock) {
            pendingWrittenBatch.clear()
        }
        verifiedWrittenHashes.clear()
        failedStreamKeys.clear()
        stage2InFlightBytes.set(0L)
        stage2JobCount.set(0)
        totalWrittenBytes.set(0L)
        val now = System.currentTimeMillis()
        lastActivityAtMs.set(now)
        lastIdleFlowRetryMs = now
        windowStartMs.set(now)
        windowBytes.set(0L)
        lastProgressEmitMs.set(0L)
        pendingProgressDelta.set(0L)
        synchronized(verifyWaitLock) {
            verifyWaitLock.notifyAll()
        }
        if (emitFlow) {
            emitFlowControl(force = true)
        }
    }

    fun ingestFrame(frameBytes: ByteArray) {
        if (shutDown.get() || !running.get()) return
        if (isHeapPressureHigh(0.88)) {
            writePaused.set(true)
            emitFlowControl(force = true)
            bufferPool.trimIdle(0L)
            var waitWaits = 0
            while (waitWaits < 12 && running.get() && !shutDown.get() && isHeapPressureHigh(0.88)) {
                try {
                    Thread.sleep(25L)
                } catch (_: InterruptedException) {
                    return
                }
                waitWaits++
            }
        }
        val frames: List<DecodedChunkFrame> = try {
            SyncBinaryCodec.decodeBinaryFrame(frameBytes, bufferPool)
        } catch (oom: OutOfMemoryError) {
            writePaused.set(true)
            emitFlowControl(force = true)
            bufferPool.trimIdle(0L)
            System.gc()
            try {
                Thread.sleep(50L)
            } catch (_: InterruptedException) {
                return
            }
            try {
                SyncBinaryCodec.decodeBinaryFrame(frameBytes, bufferPool)
            } catch (t2: Throwable) {
                onError("frame-decode", "${t2.javaClass.simpleName} (heap=${heapStatsLabel()}): ${t2.message ?: "デコード失敗"}")
                return
            }
        } catch (t: Throwable) {
            onError("frame-decode", "${t.javaClass.simpleName}: ${t.message ?: "デコード失敗"}")
            return
        }
        if (frames.isEmpty()) return

        lastActivityAtMs.set(System.currentTimeMillis())
        synchronized(stage1Lock) {
            val now = System.currentTimeMillis()
            for (item in frames) {
                val h = item.header
                if (activeTransferId.isNotEmpty() && h.transferId != activeTransferId) {
                    item.pooledBuffer.release()
                    continue
                }
                val fileKey = "${h.transferId}::${h.relativePath}"
                val entry = incomingFiles.getOrPut(fileKey) {
                    IncomingFile(
                        fileKey = fileKey,
                        transferId = h.transferId,
                        relativePath = h.relativePath,
                        totalSize = h.totalSize,
                        totalChunks = h.totalChunks.coerceAtLeast(1),
                        lastModified = h.lastModified,
                        sourceHash = h.sourceHash,
                        lastChunkAtMs = now
                    )
                }
                entry.lastChunkAtMs = now
                if (!h.sourceHash.isNullOrEmpty()) {
                    entry.sourceHash = h.sourceHash
                }
                if (!entry.chunks.containsKey(h.chunkIndex)) {
                    val len = item.pooledBuffer.buffer.remaining().toLong()
                    entry.chunks[h.chunkIndex] = item.pooledBuffer
                    entry.bufferedBytes += len
                    stage1BufferedBytes.addAndGet(len)
                } else {
                    item.pooledBuffer.release()
                }
            }
            pumpStage1ToStage2Locked()
        }
        emitFlowControl(force = false)
        applyIngressBackpressureIfNeeded()
    }

    private fun applyIngressBackpressureIfNeeded() {
        var sleptMs = 0L
        while (running.get() && !shutDown.get() && sleptMs < 2000L) {
            val used = stage1BufferedBytes.get() + stage2InFlightBytes.get()
            val stagedFiles = stage2JobCount.get() + synchronized(stage1Lock) { incomingFiles.size }
            val deadlockNeedsChunk = synchronized(stage1Lock) { hasDeadlockRiskLocked() }
            val criticalHeap = isHeapPressureHigh(0.84)
            val overHardCap = used >= WRITE_HARD_SAFETY_CAP_BYTES || stagedFiles >= WRITE_PAUSE_MAX_FILES * 2
            if (!criticalHeap && (!overHardCap || (deadlockNeedsChunk && !isHeapPressureHigh(0.90)))) {
                break
            }
            if (!writePaused.get()) {
                emitFlowControl(force = true)
            }
            if (criticalHeap) {
                bufferPool.trimIdle(4L * 1024L * 1024L)
            }
            try {
                Thread.sleep(20L)
            } catch (_: InterruptedException) {
                break
            }
            sleptMs += 20L
        }
    }

    private fun coalesceToDirectBuffer(slices: List<PooledDirectBuffer>, totalBytes: Int): PooledDirectBuffer {
        if (slices.isEmpty() || totalBytes <= 0) {
            return bufferPool.acquire(1).apply { buffer.clear().limit(0) }
        }
        if (slices.size == 1) {
            return slices[0]
        }
        val combined = bufferPool.acquire(totalBytes)
        val out = combined.buffer
        out.clear()
        for (s in slices) {
            out.put(s.buffer)
            s.release()
        }
        out.flip()
        return combined
    }

    private fun pumpStage1ToStage2Locked() {
        while (stage2InFlightBytes.get() < STAGE2_MAX_QUEUED_BYTES &&
            stage2JobCount.get() < STAGE2_MAX_QUEUED_JOBS
        ) {
            var dispatchedAny = false

            val streamKey = activeStreamingKey
            if (streamKey != null) {
                val entry = incomingFiles[streamKey]
                if (entry == null) {
                    activeStreamingKey = null
                } else if (entry.chunks.containsKey(entry.nextChunkToCoalesce)) {
                    val slices = ArrayList<PooledDirectBuffer>()
                    var blockBytes = 0
                    var isLast = false
                    while (entry.nextChunkToCoalesce < entry.totalChunks) {
                        val c = entry.chunks.remove(entry.nextChunkToCoalesce) ?: break
                        entry.nextChunkToCoalesce++
                        val len = c.buffer.remaining()
                        if (len > 0) {
                            slices.add(c)
                            blockBytes += len
                        } else {
                            c.release()
                        }
                        if (entry.nextChunkToCoalesce >= entry.totalChunks) {
                            isLast = true
                            break
                        }
                        if (blockBytes >= STREAM_BLOCK_BYTES) break
                    }
                    if (!entry.streamOpened) {
                        entry.streamOpened = true
                        stage2Queue.offer(
                            WriteJob.StreamStart(entry.fileKey, entry.transferId, entry.relativePath, entry.totalSize)
                        )
                    }
                    val buf = coalesceToDirectBuffer(slices, blockBytes)
                    entry.bufferedBytes -= blockBytes
                    stage1BufferedBytes.addAndGet(-blockBytes.toLong())
                    stage2InFlightBytes.addAndGet(blockBytes.toLong())
                    stage2JobCount.incrementAndGet()
                    stage2Queue.offer(
                        WriteJob.StreamBlock(
                            fileKey = entry.fileKey,
                            transferId = entry.transferId,
                            relativePath = entry.relativePath,
                            lastModified = entry.lastModified,
                            blockBytes = blockBytes.toLong(),
                            totalFileSize = entry.totalSize,
                            isLast = isLast,
                            sourceHash = entry.sourceHash,
                            buffer = buf
                        )
                    )
                    if (isLast) {
                        incomingFiles.remove(streamKey)
                        activeStreamingKey = null
                    }
                    dispatchedAny = true
                }
            }

            if (activeStreamingKey == null) {
                val completeIter = incomingFiles.entries.iterator()
                while (completeIter.hasNext() &&
                    stage2InFlightBytes.get() < STAGE2_MAX_QUEUED_BYTES &&
                    stage2JobCount.get() < STAGE2_MAX_QUEUED_JOBS
                ) {
                    val (_, entry) = completeIter.next()
                    if (!entry.streamOpened && entry.chunks.size == entry.totalChunks && entry.totalSize <= SINGLE_SHOT_LIMIT) {
                        val slices = ArrayList<PooledDirectBuffer>(entry.totalChunks)
                        var totalBytes = 0
                        var missing = false
                        for (i in 0 until entry.totalChunks) {
                            val c = entry.chunks.remove(i)
                            if (c == null) {
                                missing = true
                                break
                            }
                            val len = c.buffer.remaining()
                            if (len > 0) {
                                slices.add(c)
                                totalBytes += len
                            } else {
                                c.release()
                            }
                        }
                        if (!missing) {
                            val buf = coalesceToDirectBuffer(slices, totalBytes)
                            stage1BufferedBytes.addAndGet(-entry.bufferedBytes)
                            completeIter.remove()
                            stage2InFlightBytes.addAndGet(totalBytes.toLong())
                            stage2JobCount.incrementAndGet()
                            stage2Queue.offer(
                                WriteJob.CompleteFile(
                                    transferId = entry.transferId,
                                    relativePath = entry.relativePath,
                                    lastModified = entry.lastModified,
                                    sourceHash = entry.sourceHash,
                                    totalBytes = totalBytes.toLong(),
                                    buffer = buf
                                )
                            )
                            dispatchedAny = true
                        }
                    } else if (!entry.streamOpened && entry.totalSize > SINGLE_SHOT_LIMIT && entry.chunks.containsKey(0)) {
                        activeStreamingKey = entry.fileKey
                        dispatchedAny = true
                        break
                    }
                }
            }

            if (!dispatchedAny) break
        }
    }

    private fun hasDeadlockRiskLocked(): Boolean {
        val streamKey = activeStreamingKey
        if (streamKey != null) {
            val entry = incomingFiles[streamKey]
            if (entry != null && !entry.chunks.containsKey(entry.nextChunkToCoalesce)) {
                return true
            }
        }
        return writerWaitingForStreamChunk.get() ||
            (stage2Queue.isEmpty() && stage2InFlightBytes.get() == 0L && incomingFiles.isNotEmpty())
    }

    private fun emitFlowControl(force: Boolean) {
        val used = stage1BufferedBytes.get() + stage2InFlightBytes.get()
        val prev = writePaused.get()
        var stagedFiles = stage2JobCount.get()
        val deadlockNeedsChunk = synchronized(stage1Lock) {
            stagedFiles += incomingFiles.size
            hasDeadlockRiskLocked()
        }
        val heapHigh = isHeapPressureHigh(0.86)
        val heapCritical = isHeapPressureHigh(0.94)
        val stagingQuotaFull = stagingManager?.isQuotaExceeded() == true
        val stagingCanResume = stagingManager?.shouldResumeAfterQuota() != false
        if (heapHigh) {
            bufferPool.trimIdle(4L * 1024L * 1024L)
        }

        val nextPaused = when {
            stagingQuotaFull -> true
            // Unblock sender whenever the writer is waiting for a missing chunk or completely idle,
            // unless JVM heap is truly critical (>= 94%) or staging quota is full.
            deadlockNeedsChunk &&
                !heapCritical &&
                used < WRITE_HARD_SAFETY_CAP_BYTES + 32L * 1024L * 1024L &&
                stagedFiles < WRITE_PAUSE_MAX_FILES * 2 -> false
            !prev && (heapHigh || used >= WRITE_PAUSE_THRESHOLD_BYTES || stagedFiles >= WRITE_PAUSE_MAX_FILES) -> true
            prev && stagingCanResume && !isHeapPressureHigh(0.74) && used <= WRITE_RESUME_THRESHOLD_BYTES && stagedFiles <= WRITE_RESUME_MAX_FILES -> false
            else -> prev
        }
        writePaused.set(nextPaused)

        val now = System.currentTimeMillis()
        if (force || nextPaused != prev || now - lastFlowEmitMs >= 180L) {
            lastFlowEmitMs = now
            onFlowControl(used, WRITE_BUFFER_CAPACITY_BYTES, nextPaused)
        }
    }

    private fun queueWrittenInfo(info: WrittenFileInfo, flushNow: Boolean) {
        val batchToFlush: List<WrittenFileInfo>? = synchronized(pendingBatchLock) {
            pendingWrittenBatch.add(info)
            val now = System.currentTimeMillis()
            if (flushNow || pendingWrittenBatch.size >= 32 || now - lastWrittenBatchFlushMs >= 45L) {
                lastWrittenBatchFlushMs = now
                val copy = pendingWrittenBatch.toList()
                pendingWrittenBatch.clear()
                copy
            } else {
                null
            }
        }
        if (batchToFlush != null && batchToFlush.isNotEmpty()) {
            onFilesWrittenBatch(batchToFlush)
        }
    }

    private fun flushPendingWrittenBatch() {
        val batchToFlush: List<WrittenFileInfo> = synchronized(pendingBatchLock) {
            if (pendingWrittenBatch.isEmpty()) return
            lastWrittenBatchFlushMs = System.currentTimeMillis()
            val copy = pendingWrittenBatch.toList()
            pendingWrittenBatch.clear()
            copy
        }
        onFilesWrittenBatch(batchToFlush)
    }

    private fun enqueueHotVerify(
        transferId: String,
        relativePath: String,
        expectedSize: Long,
        expectedHash: String?,
        effectiveMtime: Long
    ) {
        val gen = rxGeneration.get()
        while (inFlightVerifications.get() >= MAX_IN_FLIGHT_HOT_VERIFIES &&
            running.get() && !shutDown.get() && gen == rxGeneration.get()
        ) {
            synchronized(verifyWaitLock) {
                try {
                    verifyWaitLock.wait(10L)
                } catch (_: InterruptedException) {
                    return
                }
            }
        }
        if (shutDown.get() || !running.get() || gen != rxGeneration.get()) return
        inFlightVerifications.incrementAndGet()
        try {
            shaRxExecutor.execute {
                try {
                    if (shutDown.get() || !running.get() || gen != rxGeneration.get()) return@execute
                    val (actualSize, actualHash) = safEngine.computeSha256Direct(
                        relativePath,
                        bufferPool,
                        expectedSize
                    ) {
                        shutDown.get() || !running.get() || gen != rxGeneration.get()
                    }
                    if (shutDown.get() || !running.get() || gen != rxGeneration.get()) return@execute

                    val sizeOk = actualSize == expectedSize
                    val hashOk = expectedHash.isNullOrEmpty() || actualHash == expectedHash
                    if (sizeOk && hashOk) {
                        if (verifiedWrittenHashes.size < 1024) {
                            verifiedWrittenHashes[relativePath] = actualSize to actualHash
                        }
                        val actualMtime = safEngine.getFileLastModified(relativePath, effectiveMtime)
                        queueWrittenInfo(
                            WrittenFileInfo(
                                transferId = transferId,
                                relativePath = relativePath,
                                destSize = actualSize,
                                destLastModified = actualMtime,
                                sourceHash = actualHash
                            ),
                            flushNow = stage2Queue.isEmpty()
                        )
                    } else {
                        verifiedWrittenHashes.remove(relativePath)
                        safEngine.deleteRelativeFile(relativePath)
                        onHashMismatch(transferId, relativePath, expectedHash ?: "", actualHash)
                    }
                } catch (t: Throwable) {
                    if (!shutDown.get() && running.get() && gen == rxGeneration.get()) {
                        onError(relativePath, "書込後SHA検証例外 (${t.javaClass.simpleName}): ${t.message ?: "unknown"}")
                        verifiedWrittenHashes.remove(relativePath)
                        try { safEngine.deleteRelativeFile(relativePath) } catch (_: Throwable) {}
                        onHashMismatch(transferId, relativePath, expectedHash ?: "", "")
                    }
                } finally {
                    if (inFlightVerifications.decrementAndGet() < MAX_IN_FLIGHT_HOT_VERIFIES) {
                        synchronized(verifyWaitLock) {
                            verifyWaitLock.notifyAll()
                        }
                    }
                }
            }
        } catch (t: Throwable) {
            onError(relativePath, "SHA検証キュー投入エラー (${t.javaClass.simpleName}): ${t.message ?: "unknown"}")
            if (inFlightVerifications.decrementAndGet() < MAX_IN_FLIGHT_HOT_VERIFIES) {
                synchronized(verifyWaitLock) {
                    verifyWaitLock.notifyAll()
                }
            }
        }
    }

    private fun finalizeWrittenFileInline(
        transferId: String,
        relativePath: String,
        expectedSize: Long,
        expectedHash: String?,
        effectiveMtime: Long,
        inlineShaHex: String,
        stagedFile: File?
    ) {
        val hashOk = expectedHash.isNullOrEmpty() || inlineShaHex == expectedHash
        if (!hashOk) {
            verifiedWrittenHashes.remove(relativePath)
            if (stagedFile != null) {
                stagingManager?.deleteTempFileQuietly(stagedFile)
            } else {
                try {
                    safEngine.deleteRelativeFile(relativePath)
                } catch (_: Throwable) {
                }
            }
            onHashMismatch(transferId, relativePath, expectedHash ?: "", inlineShaHex)
            return
        }

        if (stagedFile != null && stagingManager != null) {
            // Fast 2-stage path: file landed safely on internal flash (UFS) & passed inline SHA.
            // Store hash so sender gets instant verification ACK while background thread commits to SD.
            if (verifiedWrittenHashes.size < 32768) {
                verifiedWrittenHashes[relativePath] = expectedSize to inlineShaHex
            }
            stagingManager.markStaged(
                transferId = transferId,
                relativePath = relativePath,
                stagedFile = stagedFile,
                expectedSize = expectedSize,
                lastModified = effectiveMtime,
                verifiedHash = inlineShaHex
            )
        } else {
            // Direct SD write path: do NOT read back from SD card here (avoids R/W contention!).
            // If staging mode was active (huge single-file fallback), register it for batch SD verify.
            if (stagingManager?.isStagingActive() == true) {
                if (verifiedWrittenHashes.size < 32768) {
                    verifiedWrittenHashes[relativePath] = expectedSize to inlineShaHex
                }
                stagingManager.markDirectCommitted(
                    transferId = transferId,
                    relativePath = relativePath,
                    expectedSize = expectedSize,
                    lastModified = effectiveMtime,
                    expectedHash = inlineShaHex
                )
            } else {
                // Direct-only mode: leave verifiedWrittenHashes empty so post-copy sequential
                // batch SHA-256 verification reads each SD file once after ALL writes finish.
                verifiedWrittenHashes.remove(relativePath)
            }
        }

        queueWrittenInfo(
            WrittenFileInfo(
                transferId = transferId,
                relativePath = relativePath,
                destSize = expectedSize,
                destLastModified = effectiveMtime,
                sourceHash = inlineShaHex
            ),
            flushNow = stage2Queue.isEmpty()
        )
    }

    private fun runWriterLoop() {
        var openStreamHandle: AutoCloseable? = null
        var openStreamChannel: FileChannel? = null
        var openStreamKey: String? = null
        var openStreamStagedFile: File? = null
        var openStreamDigest: MessageDigest? = null

        fun closeOpenStream() {
            try {
                openStreamHandle?.close()
            } catch (_: Throwable) {
            }
            openStreamHandle = null
            openStreamChannel = null
            openStreamKey = null
            openStreamStagedFile = null
            openStreamDigest = null
        }

        try {
            while (running.get() && !shutDown.get()) {
                try {
                    val job = stage2Queue.poll(60, TimeUnit.MILLISECONDS)
                    if (job == null) {
                        if (openStreamKey != null && synchronized(stage1Lock) { activeStreamingKey != openStreamKey }) {
                            val orphanedStaged = openStreamStagedFile
                            closeOpenStream()
                            stagingManager?.deleteTempFileQuietly(orphanedStaged)
                        }
                        flushPendingWrittenBatch()
                        val nowIdle = System.currentTimeMillis()
                        if (nowIdle - lastIdleFlowRetryMs >= 900L) {
                            lastIdleFlowRetryMs = nowIdle
                            val shouldReEmit = writePaused.get() || synchronized(stage1Lock) {
                                pumpStage1ToStage2Locked()
                                incomingFiles.isNotEmpty()
                            }
                            if (shouldReEmit && activeTransferId.isNotEmpty()) {
                                if (isHeapPressureHigh(0.84)) {
                                    bufferPool.trimIdle(4L * 1024L * 1024L)
                                }
                                emitFlowControl(force = true)
                            }
                        }
                        continue
                    }
                    when (job) {
                        is WriteJob.CompleteFile -> {
                            var tempFile: File? = null
                            try {
                                val useStaging = stagingManager?.canStageSingleFile(job.totalBytes) == true
                                val digest = MessageDigest.getInstance("SHA-256")
                                val dupForSha = job.buffer.buffer.slice()
                                if (dupForSha.hasRemaining()) {
                                    digest.update(dupForSha)
                                }
                                val inlineShaHex = StorageSafEngine.bytesToHex(digest.digest())
                                val preserveTs = preserveTimestampProvider()
                                val preferCapture = preferCaptureTimestampProvider()
                                var inMemoryCaptureMs: Long? = null
                                if (!useStaging && preferCapture && MediaTimestampExtractor.isImageFile(job.relativePath) && job.totalBytes in 64L..(4L * 1024L * 1024L)) {
                                    val sliceForExif = job.buffer.buffer.slice()
                                    val exifBytes = ByteArray(sliceForExif.remaining())
                                    sliceForExif.get(exifBytes)
                                    inMemoryCaptureMs = MediaTimestampExtractor.extractImageFromBytes(job.relativePath, exifBytes)
                                }

                                val effectiveMtime: Long
                                if (useStaging && stagingManager != null) {
                                    val (sf, handle, channel) = stagingManager.openStagingWriteChannel(job.transferId, job.relativePath)
                                    tempFile = sf
                                    handle.use {
                                        while (job.buffer.buffer.hasRemaining()) {
                                            channel.write(job.buffer.buffer)
                                        }
                                    }
                                    val captureMs = if (preferCapture && MediaTimestampExtractor.isMediaFile(job.relativePath)) {
                                        MediaTimestampExtractor.extractFromFile(job.relativePath, sf)
                                    } else {
                                        null
                                    }
                                    val targetMs = MediaTimestampExtractor.resolveTargetTimestampMs(
                                        sourceLastModifiedMs = job.lastModified,
                                        captureTimestampMs = captureMs,
                                        preserveTimestamp = preserveTs,
                                        preferCaptureTimestamp = preferCapture
                                    )
                                    if (targetMs > 0L) {
                                        try { sf.setLastModified(targetMs) } catch (_: Throwable) {}
                                    }
                                    effectiveMtime = if (targetMs > 0L) targetMs else System.currentTimeMillis()
                                } else {
                                    val (handle, channel) = safEngine.openWriteChannel(job.relativePath)
                                    handle.use {
                                        while (job.buffer.buffer.hasRemaining()) {
                                            channel.write(job.buffer.buffer)
                                        }
                                    }
                                    val captureMs = when {
                                        !preferCapture || !MediaTimestampExtractor.isMediaFile(job.relativePath) -> null
                                        inMemoryCaptureMs != null -> inMemoryCaptureMs
                                        else -> safEngine.extractMediaCaptureTimeMs(job.relativePath)
                                    }
                                    val targetMs = MediaTimestampExtractor.resolveTargetTimestampMs(
                                        sourceLastModifiedMs = job.lastModified,
                                        captureTimestampMs = captureMs,
                                        preserveTimestamp = preserveTs,
                                        preferCaptureTimestamp = preferCapture
                                    )
                                    effectiveMtime = if (targetMs > 0L) {
                                        safEngine.preserveLastModified(job.relativePath, targetMs)
                                    } else {
                                        safEngine.getFileLastModified(job.relativePath)
                                    }
                                }
                                recordWrittenBytes(job.totalBytes, job.relativePath, forceEmit = stage2Queue.isEmpty())
                                finalizeWrittenFileInline(
                                    transferId = job.transferId,
                                    relativePath = job.relativePath,
                                    expectedSize = job.totalBytes,
                                    expectedHash = job.sourceHash,
                                    effectiveMtime = effectiveMtime,
                                    inlineShaHex = inlineShaHex,
                                    stagedFile = tempFile
                                )
                            } catch (t: Throwable) {
                                stagingManager?.deleteTempFileQuietly(tempFile)
                                onError(job.relativePath, "${t.javaClass.simpleName}: ${t.message ?: "書き込み失敗"}")
                            } finally {
                                job.buffer.release()
                                stage2InFlightBytes.addAndGet(-job.totalBytes)
                                stage2JobCount.updateAndGet { c -> (c - 1).coerceAtLeast(0) }
                            }
                        }

                        is WriteJob.StreamStart -> {
                            failedStreamKeys.remove(job.fileKey)
                            val prevStaged = openStreamStagedFile
                            closeOpenStream()
                            stagingManager?.deleteTempFileQuietly(prevStaged)
                            try {
                                val useStaging = stagingManager?.canStageSingleFile(job.totalSize) == true
                                if (useStaging && stagingManager != null) {
                                    val (sf, h, ch) = stagingManager.openStagingWriteChannel(job.transferId, job.relativePath)
                                    openStreamStagedFile = sf
                                    openStreamHandle = h
                                    openStreamChannel = ch
                                } else {
                                    val (h, ch) = safEngine.openWriteChannel(job.relativePath)
                                    openStreamStagedFile = null
                                    openStreamHandle = h
                                    openStreamChannel = ch
                                }
                                openStreamDigest = MessageDigest.getInstance("SHA-256")
                                openStreamKey = job.fileKey
                            } catch (t: Throwable) {
                                stagingManager?.deleteTempFileQuietly(openStreamStagedFile)
                                closeOpenStream()
                                failedStreamKeys.add(job.fileKey)
                                onError(job.relativePath, "${t.javaClass.simpleName}: ${t.message ?: "ストリーム作成失敗"}")
                            }
                        }

                        is WriteJob.StreamBlock -> {
                            try {
                                val ch = if (openStreamKey == job.fileKey) openStreamChannel else null
                                val digest = if (openStreamKey == job.fileKey) openStreamDigest else null
                                val streamFailed = failedStreamKeys.contains(job.fileKey)
                                if (ch != null) {
                                    val dupForSha = job.buffer.buffer.slice()
                                    if (digest != null && dupForSha.hasRemaining()) {
                                        digest.update(dupForSha)
                                    }
                                    while (job.buffer.buffer.hasRemaining()) {
                                        ch.write(job.buffer.buffer)
                                    }
                                    recordWrittenBytes(job.blockBytes, job.relativePath, forceEmit = job.isLast || stage2Queue.isEmpty())
                                }
                                if (job.isLast) {
                                    val finishedStaged = openStreamStagedFile
                                    val finishedHex = try {
                                        digest?.let { StorageSafEngine.bytesToHex(it.digest()) } ?: ""
                                    } catch (_: Throwable) {
                                        ""
                                    }
                                    closeOpenStream()
                                    writerWaitingForStreamChunk.set(false)
                                    if (streamFailed || ch == null) {
                                        stagingManager?.deleteTempFileQuietly(finishedStaged)
                                        failedStreamKeys.remove(job.fileKey)
                                        if (!streamFailed) {
                                            onError(job.relativePath, "ストリーム書き込み先ハンドルが閉じていました")
                                        }
                                    } else {
                                        val preserveTs = preserveTimestampProvider()
                                        val preferCapture = preferCaptureTimestampProvider()
                                        val effectiveMtime = if (finishedStaged != null) {
                                            val captureMs = if (preferCapture && MediaTimestampExtractor.isMediaFile(job.relativePath)) {
                                                MediaTimestampExtractor.extractFromFile(job.relativePath, finishedStaged)
                                            } else {
                                                null
                                            }
                                            val targetMs = MediaTimestampExtractor.resolveTargetTimestampMs(
                                                sourceLastModifiedMs = job.lastModified,
                                                captureTimestampMs = captureMs,
                                                preserveTimestamp = preserveTs,
                                                preferCaptureTimestamp = preferCapture
                                            )
                                            if (targetMs > 0L) {
                                                try { finishedStaged.setLastModified(targetMs) } catch (_: Throwable) {}
                                                targetMs
                                            } else {
                                                System.currentTimeMillis()
                                            }
                                        } else {
                                            val captureMs = if (preferCapture && MediaTimestampExtractor.isMediaFile(job.relativePath)) {
                                                safEngine.extractMediaCaptureTimeMs(job.relativePath)
                                            } else {
                                                null
                                            }
                                            val targetMs = MediaTimestampExtractor.resolveTargetTimestampMs(
                                                sourceLastModifiedMs = job.lastModified,
                                                captureTimestampMs = captureMs,
                                                preserveTimestamp = preserveTs,
                                                preferCaptureTimestamp = preferCapture
                                            )
                                            if (targetMs > 0L) {
                                                safEngine.preserveLastModified(job.relativePath, targetMs)
                                            } else {
                                                safEngine.getFileLastModified(job.relativePath)
                                            }
                                        }
                                        finalizeWrittenFileInline(
                                            transferId = job.transferId,
                                            relativePath = job.relativePath,
                                            expectedSize = job.totalFileSize,
                                            expectedHash = job.sourceHash,
                                            effectiveMtime = effectiveMtime,
                                            inlineShaHex = finishedHex,
                                            stagedFile = finishedStaged
                                        )
                                    }
                                } else {
                                    writerWaitingForStreamChunk.set(stage2Queue.isEmpty())
                                }
                            } catch (t: Throwable) {
                                val errStaged = openStreamStagedFile
                                closeOpenStream()
                                stagingManager?.deleteTempFileQuietly(errStaged)
                                failedStreamKeys.add(job.fileKey)
                                onError(job.relativePath, "${t.javaClass.simpleName}: ${t.message ?: "ブロック書き込み失敗"}")
                            } finally {
                                job.buffer.release()
                                stage2InFlightBytes.addAndGet(-job.blockBytes)
                                stage2JobCount.updateAndGet { c -> (c - 1).coerceAtLeast(0) }
                            }
                        }
                    }

                    synchronized(stage1Lock) {
                        pumpStage1ToStage2Locked()
                    }
                    emitFlowControl(force = stage2Queue.isEmpty())
                } catch (_: InterruptedException) {
                    break
                } catch (t: Throwable) {
                    if (running.get() && !shutDown.get()) {
                        onError("", "書込ループ例外 (${t.javaClass.simpleName}): ${t.message ?: "unknown"}")
                    }
                }
            }
        } finally {
            try {
                flushPendingWrittenBatch()
            } catch (_: Throwable) {
            }
            val leftover = openStreamStagedFile
            closeOpenStream()
            stagingManager?.deleteTempFileQuietly(leftover)
        }
    }

    private fun recordWrittenBytes(delta: Long, activePath: String, forceEmit: Boolean = false) {
        val total = totalWrittenBytes.addAndGet(delta)
        val wBytes = windowBytes.addAndGet(delta)
        val pendingDelta = pendingProgressDelta.addAndGet(delta)
        val now = System.currentTimeMillis()
        lastActivityAtMs.set(now)
        val elapsed = (now - windowStartMs.get()).coerceAtLeast(100L)
        val bps = (wBytes * 1000L) / elapsed
        if (elapsed >= 2000L) {
            windowStartMs.set(now)
            windowBytes.set(0L)
        }
        val prevEmit = lastProgressEmitMs.get()
        if (forceEmit || now - prevEmit >= 100L) {
            if (lastProgressEmitMs.compareAndSet(prevEmit, now) || forceEmit) {
                val emitDelta = pendingProgressDelta.getAndSet(0L)
                onProgressBytes(if (emitDelta > 0L) emitDelta else pendingDelta, bps, total, activePath)
            }
        }
    }

    fun getTotalWrittenBytes(): Long = totalWrittenBytes.get()

    fun shutdown() {
        shutDown.set(true)
        running.set(false)
        reset("", emitFlow = false)
        writerExecutor.shutdownNow()
        shaRxExecutor.shutdownNow()
    }
}

/**
 * Multi-Worker Sender Producer-Consumer Pipeline:
 * - Producers (storage reader workers + independent TX SHA-256 thread SyncBridge-ShaTx):
 *   read files directly into PooledDirectBuffers (ByteBuffer.allocateDirect) and offload SHA-256
 *   computation asynchronously onto SyncBridge-ShaTx so CPU hashing overlaps storage I/O waits.
 *   Small files (<= 128 KB) are batched into SBAT frames and large files stream in 1 MB chunks.
 * - Consumers (2 shared network lane worker threads): pull frames dynamically from a single shared
 *   readQueue across both small-file batches and large chunks so both transfer buffers stay busy
 *   regardless of file size mix. Also supports immediate hash-mismatch retransmission.
 */
class SenderReadPipeline(
    private val safEngine: StorageSafEngine,
    private val bufferPool: DirectBufferPool,
    private val laneManager: DataLaneManager,
    private val onProgress: (deltaBytes: Long, netSendBps: Long, readBps: Long, readQueueBytes: Long, currentFile: String) -> Unit,
    private val onHashComputed: (relPath: String, sha256: String) -> Unit,
    private val onError: (String, String) -> Unit,
    private val onAllEnqueued: () -> Unit,
    private val onFileForceFailed: (String) -> Unit = {}
) {
    companion object {
        const val READER_WORKERS = 3
        const val CHUNK_SIZE_BYTES = 1024 * 1024 // 1 MB chunks
        const val SMALL_FILE_BATCH_THRESHOLD = 128 * 1024
        const val MAX_BATCH_ITEMS = 16
        const val MAX_BATCH_BYTES = 512 * 1024
        const val MAX_QUEUED_READ_BYTES = 32L * 1024L * 1024L
        const val MAX_HASH_MISMATCH_RETRIES = 5
    }

    private class OutboundJob(
        val items: List<Pair<ChunkHeader, PooledDirectBuffer>>,
        val byteLen: Int
    ) {
        fun releaseAll() {
            for ((_, buf) in items) buf.release()
        }
    }

    private class PendingSmallItem(
        val meta: FileEntryMeta,
        val pooled: PooledDirectBuffer,
        val shaFuture: CompletableFuture<String>
    )

    private val readerExecutor = Executors.newFixedThreadPool(READER_WORKERS) { r ->
        Thread(r, "SyncBridge-Reader").apply { isDaemon = true }
    }
    private val shaTxExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-ShaTx").apply { isDaemon = true }
    }
    private val senderExecutor = Executors.newFixedThreadPool(DataLaneManager.LANE_COUNT) { r ->
        Thread(r, "SyncBridge-NetLane").apply { isDaemon = true }
    }

    private val queue = LinkedBlockingQueue<OutboundJob>()
    private val pendingFileQueue = ConcurrentLinkedQueue<FileEntryMeta>()
    private val activeMetaByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val unresolvedPaths = ConcurrentHashMap.newKeySet<String>()
    private val perFileRetryCounts = ConcurrentHashMap<String, Int>()
    private val hashMismatchRetryCount = AtomicInteger(0)
    private val activeReadingFiles = AtomicInteger(0)

    private val queuedReadBytes = AtomicLong(0L)
    private val totalReadBytes = AtomicLong(0L)
    private val remotePaused = AtomicBoolean(false)
    private val pausedSinceMs = AtomicLong(0L)
    private val lastSendProgressAtMs = AtomicLong(System.currentTimeMillis())
    private val lastAckAtMs = AtomicLong(System.currentTimeMillis())
    private val cancelled = AtomicBoolean(false)
    private val shutDown = AtomicBoolean(false)
    private val readerFinished = AtomicBoolean(false)
    private val readWindowStartMs = AtomicLong(System.currentTimeMillis())
    private val readWindowBytes = AtomicLong(0L)
    private val currentReadBps = AtomicLong(0L)

    fun setRemotePaused(paused: Boolean) {
        val prev = remotePaused.getAndSet(paused)
        if (paused && !prev) {
            pausedSinceMs.set(System.currentTimeMillis())
        } else if (!paused) {
            pausedSinceMs.set(0L)
        }
    }

    fun forceUnpause() {
        remotePaused.set(false)
        pausedSinceMs.set(0L)
    }

    fun getStallSnapshot(): SenderStallSnapshot {
        val now = System.currentTimeMillis()
        val pausedAt = pausedSinceMs.get()
        return SenderStallSnapshot(
            remotePaused = remotePaused.get(),
            pausedForMs = if (remotePaused.get() && pausedAt > 0L) (now - pausedAt).coerceAtLeast(0L) else 0L,
            idleSinceProgressMs = (now - lastSendProgressAtMs.get()).coerceAtLeast(0L),
            idleSinceAckMs = (now - lastAckAtMs.get()).coerceAtLeast(0L),
            queuedReadBytes = queuedReadBytes.get(),
            pendingFileCount = pendingFileQueue.size,
            activeReadingCount = activeReadingFiles.get(),
            unresolvedCount = unresolvedPaths.size,
            readerFinished = readerFinished.get(),
            sampleUnresolvedPaths = unresolvedPaths.take(5)
        )
    }

    fun reenqueueUnresolvedFiles(maxCount: Int = 64): Pair<List<String>, List<String>> {
        if (cancelled.get() || shutDown.get()) return emptyList<String>() to emptyList()
        val retried = ArrayList<String>()
        val permanentlyFailed = ArrayList<String>()
        for (relPath in unresolvedPaths.toList()) {
            if (retried.size >= maxCount) break
            val meta = activeMetaByPath[relPath]
            if (meta == null) {
                unresolvedPaths.remove(relPath)
                permanentlyFailed.add(relPath)
                continue
            }
            val attempt = perFileRetryCounts.compute(relPath) { _, prev -> (prev ?: 0) + 1 } ?: 1
            if (attempt > MAX_HASH_MISMATCH_RETRIES) {
                unresolvedPaths.remove(relPath)
                permanentlyFailed.add(relPath)
                onFileForceFailed(relPath)
                continue
            }
            hashMismatchRetryCount.incrementAndGet()
            pendingFileQueue.offer(meta)
            retried.add(relPath)
        }
        val now = System.currentTimeMillis()
        lastAckAtMs.set(now)
        lastSendProgressAtMs.set(now)
        return retried to permanentlyFailed
    }

    fun getQueuedReadBytes(): Long = queuedReadBytes.get()

    fun getTotalReadBytes(): Long = totalReadBytes.get()

    fun getHashMismatchRetryCount(): Int = hashMismatchRetryCount.get()

    fun markFileAcked(relativePath: String) {
        lastAckAtMs.set(System.currentTimeMillis())
        unresolvedPaths.remove(relativePath)
    }

    fun markFileFailed(relativePath: String) {
        lastAckAtMs.set(System.currentTimeMillis())
        unresolvedPaths.remove(relativePath)
    }

    fun retryHashMismatch(relativePath: String): Boolean {
        if (cancelled.get() || shutDown.get()) return false
        lastAckAtMs.set(System.currentTimeMillis())
        val meta = activeMetaByPath[relativePath] ?: return false
        val attempt = perFileRetryCounts.compute(relativePath) { _, prev -> (prev ?: 0) + 1 } ?: 1
        if (attempt > MAX_HASH_MISMATCH_RETRIES) {
            unresolvedPaths.remove(relativePath)
            return false
        }
        hashMismatchRetryCount.incrementAndGet()
        unresolvedPaths.add(relativePath)
        pendingFileQueue.offer(meta)
        return true
    }

    fun startSending(transferId: String, files: List<FileEntryMeta>) {
        if (shutDown.get()) return
        cancel()
        bufferPool.prewarm(1024 * 1024, 8)
        cancelled.set(false)
        readerFinished.set(false)
        remotePaused.set(false)
        pausedSinceMs.set(0L)
        val nowStart = System.currentTimeMillis()
        lastSendProgressAtMs.set(nowStart)
        lastAckAtMs.set(nowStart)
        totalReadBytes.set(0L)
        readWindowStartMs.set(nowStart)
        readWindowBytes.set(0L)
        currentReadBps.set(0L)
        hashMismatchRetryCount.set(0)
        perFileRetryCounts.clear()
        activeMetaByPath.clear()
        unresolvedPaths.clear()
        pendingFileQueue.clear()

        for (f in files) {
            activeMetaByPath[f.relativePath] = f
            unresolvedPaths.add(f.relativePath)
            pendingFileQueue.offer(f)
        }

        val workerCount = files.size.coerceIn(1, READER_WORKERS)
        val readerRemaining = AtomicInteger(workerCount)

        for (w in 0 until workerCount) {
            try {
                readerExecutor.execute {
                    try {
                        runReaderWorkerLoop(transferId)
                    } catch (_: Throwable) {
                    } finally {
                        if (readerRemaining.decrementAndGet() == 0) {
                            readerFinished.set(true)
                        }
                    }
                }
            } catch (_: Throwable) {
                if (readerRemaining.decrementAndGet() == 0) {
                    readerFinished.set(true)
                }
            }
        }

        val latchCounter = AtomicInteger(DataLaneManager.LANE_COUNT)
        for (laneIdx in 0 until DataLaneManager.LANE_COUNT) {
            try {
                senderExecutor.execute {
                    try {
                        runSenderLaneLoop(laneIdx)
                    } catch (_: Throwable) {
                    } finally {
                        if (latchCounter.decrementAndGet() == 0 && !cancelled.get() && !shutDown.get()) {
                            try {
                                onAllEnqueued()
                            } catch (_: Throwable) {
                            }
                        }
                    }
                }
            } catch (_: Throwable) {
                latchCounter.decrementAndGet()
            }
        }
    }

    private fun recordStorageReadBytes(bytes: Long) {
        if (bytes <= 0L) return
        totalReadBytes.addAndGet(bytes)
        val wb = readWindowBytes.addAndGet(bytes)
        val now = System.currentTimeMillis()
        val elapsed = (now - readWindowStartMs.get()).coerceAtLeast(100L)
        val bps = (wb * 1000L) / elapsed
        currentReadBps.set(bps)
        if (elapsed >= 2000L) {
            readWindowStartMs.set(now)
            readWindowBytes.set(0L)
        }
    }

    private fun submitSmallFileHashAsync(
        relPath: String,
        pooled: PooledDirectBuffer
    ): CompletableFuture<String> {
        val future = CompletableFuture<String>()
        if (!pooled.retain()) {
            future.complete("")
            return future
        }
        val slice: ByteBuffer = pooled.buffer.asReadOnlyBuffer()
        try {
            shaTxExecutor.execute {
                try {
                    val digest = MessageDigest.getInstance("SHA-256")
                    digest.update(slice)
                    val hex = StorageSafEngine.bytesToHex(digest.digest())
                    onHashComputed(relPath, hex)
                    future.complete(hex)
                } catch (t: Throwable) {
                    future.completeExceptionally(t)
                } finally {
                    pooled.release()
                }
            }
        } catch (t: Throwable) {
            pooled.release()
            future.completeExceptionally(t)
        }
        return future
    }

    private fun submitStreamChunkHashAsync(
        relPath: String,
        digest: MessageDigest,
        pooled: PooledDirectBuffer,
        isLast: Boolean
    ): CompletableFuture<String?> {
        val future = CompletableFuture<String?>()
        if (!pooled.retain()) {
            future.complete(null)
            return future
        }
        val slice: ByteBuffer = pooled.buffer.asReadOnlyBuffer()
        try {
            shaTxExecutor.execute {
                try {
                    digest.update(slice)
                    if (isLast) {
                        val hex = StorageSafEngine.bytesToHex(digest.digest())
                        onHashComputed(relPath, hex)
                        future.complete(hex)
                    } else {
                        future.complete(null)
                    }
                } catch (t: Throwable) {
                    future.completeExceptionally(t)
                } finally {
                    pooled.release()
                }
            }
        } catch (t: Throwable) {
            pooled.release()
            future.completeExceptionally(t)
        }
        return future
    }

    private fun runReaderWorkerLoop(transferId: String) {
        val batchAccum = ArrayList<PendingSmallItem>(MAX_BATCH_ITEMS)
        var batchBytes = 0

        fun flushBatch() {
            if (batchAccum.isEmpty()) return
            val ready = ArrayList<Pair<ChunkHeader, PooledDirectBuffer>>(batchAccum.size)
            for (item in batchAccum) {
                val sha = try {
                    if (!cancelled.get()) item.shaFuture.get(60, TimeUnit.SECONDS) else ""
                } catch (t: Throwable) {
                    onError(item.meta.relativePath, "SHA計算タイムアウト/例外 (${t.javaClass.simpleName})")
                    ""
                }
                val hdr = ChunkHeader(
                    transferId = transferId,
                    relativePath = item.meta.relativePath,
                    chunkIndex = 0,
                    totalChunks = 1,
                    totalSize = item.meta.size,
                    lastModified = item.meta.lastModified,
                    sourceHash = sha,
                    isLastChunk = true
                )
                ready.add(hdr to item.pooled)
            }
            enqueueBounded(OutboundJob(ready, batchBytes))
            batchAccum.clear()
            batchBytes = 0
        }

        try {
            while (!cancelled.get() && !shutDown.get()) {
                val meta = pendingFileQueue.poll()
                if (meta == null) {
                    flushBatch()
                    if (unresolvedPaths.isEmpty() && activeReadingFiles.get() == 0 && pendingFileQueue.isEmpty()) {
                        break
                    }
                    Thread.sleep(15)
                    continue
                }

                activeReadingFiles.incrementAndGet()
                try {
                    val totalSize = meta.size
                    if (totalSize <= SMALL_FILE_BATCH_THRESHOLD) {
                        val bufCap = totalSize.toInt().coerceAtLeast(1)
                        val pooled = bufferPool.acquire(bufCap)
                        val direct = pooled.buffer
                        direct.clear()
                        var readTotal = 0
                        if (totalSize > 0L) {
                            val (handle, channel) = safEngine.openReadChannel(meta.relativePath)
                            handle.use {
                                direct.limit(totalSize.toInt())
                                while (direct.hasRemaining()) {
                                    val n = channel.read(direct)
                                    if (n <= 0) break
                                    readTotal += n
                                }
                            }
                        } else {
                            direct.limit(0)
                        }
                        direct.flip()
                        recordStorageReadBytes(readTotal.toLong())

                        val shaFuture = submitSmallFileHashAsync(meta.relativePath, pooled)
                        batchAccum.add(PendingSmallItem(meta, pooled, shaFuture))
                        batchBytes += readTotal

                        if (batchAccum.size >= MAX_BATCH_ITEMS || batchBytes >= MAX_BATCH_BYTES || pendingFileQueue.isEmpty()) {
                            flushBatch()
                        }
                        continue
                    }

                    flushBatch()

                    val totalChunks = ((totalSize + CHUNK_SIZE_BYTES - 1) / CHUNK_SIZE_BYTES).toInt().coerceAtLeast(1)
                    val digest = MessageDigest.getInstance("SHA-256")
                    val (handle, channel) = safEngine.openReadChannel(meta.relativePath)
                    handle.use {
                        for (chunkIndex in 0 until totalChunks) {
                            if (cancelled.get()) break
                            val pooled = bufferPool.acquire(CHUNK_SIZE_BYTES)
                            val direct = pooled.buffer
                            direct.clear()
                            direct.limit(CHUNK_SIZE_BYTES)
                            var readTotal = 0
                            while (direct.hasRemaining()) {
                                val n = channel.read(direct)
                                if (n <= 0) break
                                readTotal += n
                            }
                            direct.flip()
                            recordStorageReadBytes(readTotal.toLong())

                            val isLast = chunkIndex == totalChunks - 1
                            val shaFuture = submitStreamChunkHashAsync(meta.relativePath, digest, pooled, isLast)
                            val computedHash = if (isLast) {
                                try {
                                    shaFuture.get(60, TimeUnit.SECONDS)
                                } catch (t: Throwable) {
                                    onError(meta.relativePath, "SHA計算タイムアウト/例外 (${t.javaClass.simpleName})")
                                    null
                                }
                            } else null

                            val hdr = ChunkHeader(
                                transferId = transferId,
                                relativePath = meta.relativePath,
                                chunkIndex = chunkIndex,
                                totalChunks = totalChunks,
                                totalSize = totalSize,
                                lastModified = meta.lastModified,
                                sourceHash = computedHash,
                                isLastChunk = isLast
                            )
                            enqueueBounded(OutboundJob(listOf(hdr to pooled), readTotal))
                        }
                    }
                } catch (t: Throwable) {
                    unresolvedPaths.remove(meta.relativePath)
                    onError(meta.relativePath, t.message ?: "送信元読み取りエラー")
                } finally {
                    activeReadingFiles.decrementAndGet()
                }
            }
            flushBatch()
        } catch (_: InterruptedException) {
            for (item in batchAccum) item.pooled.release()
            batchAccum.clear()
        } catch (t: Throwable) {
            for (item in batchAccum) item.pooled.release()
            batchAccum.clear()
            if (!cancelled.get() && !shutDown.get()) {
                onError("", t.message ?: "送信元読み取りエラー")
            }
        }
    }

    private fun enqueueBounded(job: OutboundJob) {
        while (!cancelled.get() && queuedReadBytes.get() >= MAX_QUEUED_READ_BYTES) {
            Thread.sleep(8)
        }
        if (cancelled.get()) {
            job.releaseAll()
            return
        }
        queuedReadBytes.addAndGet(job.byteLen.toLong())
        queue.offer(job)
    }

    private fun runSenderLaneLoop(laneIdx: Int) {
        var winStart = System.currentTimeMillis()
        var winBytes = 0L

        try {
            while (!cancelled.get() && !shutDown.get()) {
                if (remotePaused.get()) {
                    Thread.sleep(20)
                    continue
                }
                val job = queue.poll(30, TimeUnit.MILLISECONDS)
                if (job == null) {
                    if (readerFinished.get() && queue.isEmpty() && unresolvedPaths.isEmpty() && pendingFileQueue.isEmpty()) {
                        break
                    }
                    continue
                }
                try {
                    val frame = try {
                        SyncBinaryCodec.encodeBatch(job.items.map { it.first to it.second.buffer })
                    } catch (_: OutOfMemoryError) {
                        bufferPool.trimIdle(0L)
                        System.gc()
                        Thread.sleep(40L)
                        SyncBinaryCodec.encodeBatch(job.items.map { it.first to it.second.buffer })
                    }
                    var sendWaitMs = 0L
                    var lastSendWarnMs = 0L
                    while (!cancelled.get() && !shutDown.get()) {
                        if (remotePaused.get()) {
                            Thread.sleep(20)
                            continue
                        }
                        if (laneManager.sendOnBestLane(frame, laneIdx)) {
                            winBytes += job.byteLen
                            val now = System.currentTimeMillis()
                            lastSendProgressAtMs.set(now)
                            val elapsed = (now - winStart).coerceAtLeast(100L)
                            val bps = (winBytes * 1000L) / elapsed
                            if (elapsed >= 2000L) {
                                winStart = now
                                winBytes = 0L
                            }
                            val lastName = job.items.lastOrNull()?.first?.relativePath ?: ""
                            onProgress(
                                job.byteLen.toLong(),
                                bps,
                                currentReadBps.get(),
                                queuedReadBytes.get(),
                                lastName
                            )
                            break
                        }
                        sendWaitMs += 10L
                        if (sendWaitMs - lastSendWarnMs >= 5_000L) {
                            lastSendWarnMs = sendWaitMs
                            val lastName = job.items.lastOrNull()?.first?.relativePath ?: ""
                            onError("", "データレーン送信待機中 (${sendWaitMs / 1000L}秒 / lane=$laneIdx / open=${laneManager.openLaneCount()} / file=$lastName)")
                        }
                        Thread.sleep(10)
                    }
                } finally {
                    queuedReadBytes.addAndGet(-job.byteLen.toLong())
                    job.releaseAll()
                }
            }
        } catch (_: InterruptedException) {
        } catch (t: Throwable) {
            if (!cancelled.get() && !shutDown.get()) {
                onError("", t.message ?: "送信レーンエラー")
            }
        }
    }

    fun cancel() {
        cancelled.set(true)
        pendingFileQueue.clear()
        unresolvedPaths.clear()
        val leftover = ArrayList<OutboundJob>()
        queue.drainTo(leftover)
        for (j in leftover) j.releaseAll()
        queuedReadBytes.set(0L)
    }

    fun shutdown() {
        shutDown.set(true)
        cancel()
        readerExecutor.shutdownNow()
        shaTxExecutor.shutdownNow()
        senderExecutor.shutdownNow()
    }
}
