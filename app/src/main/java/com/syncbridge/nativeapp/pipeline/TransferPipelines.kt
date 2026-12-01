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
import java.nio.channels.FileChannel
import java.security.MessageDigest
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
    val congested: Boolean
)

interface HostDataLaneBridge {
    fun openLaneCount(): Int
    fun getLaneSnapshots(): List<LaneStatusSnapshot>
    fun sendOnBestLane(payload: ByteArray, preferredLane: Int): Boolean
    fun disconnectLanes()
}

/**
 * 4 dedicated WebSocket data lanes (/ws-data?sessionId=...&deviceId=...&lane=0..3)
 * with per-lane socket queueSize() congestion tracking, plus host-bridge support for
 * direct P2P LAN sessions.
 */
class DataLaneManager(
    private val httpClient: OkHttpClient,
    private val onInboundFrame: (Int, ByteArray) -> Unit,
    private val onLog: (String) -> Unit
) {
    companion object {
        const val LANE_COUNT = 4
        const val HIGH_WATER_PER_LANE = 4L * 1024L * 1024L
    }

    private val lanes = arrayOfNulls<WebSocket>(LANE_COUNT)
    private val laneOpen = Array(LANE_COUNT) { AtomicBoolean(false) }
    private val laneSentBytes = Array(LANE_COUNT) { AtomicLong(0L) }
    private val laneLock = Any()

    @Volatile
    private var hostBridge: HostDataLaneBridge? = null

    fun attachHostLaneBridge(bridge: HostDataLaneBridge) {
        disconnect()
        hostBridge = bridge
    }

    fun connect(baseWsUrl: String, sessionId: String, deviceId: String) {
        disconnect()
        val cleanBase = baseWsUrl.trimEnd('/')
        for (idx in 0 until LANE_COUNT) {
            laneSentBytes[idx].set(0L)
            val url = "$cleanBase/ws-data?sessionId=$sessionId&deviceId=$deviceId&lane=$idx"
            val req = Request.Builder().url(url).build()
            val ws = httpClient.newWebSocket(req, object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    laneOpen[idx].set(true)
                }

                override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
                    onInboundFrame(idx, bytes.toByteArray())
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
        return (0 until LANE_COUNT).map { idx ->
            val ws = lanes[idx]
            val open = ws != null && laneOpen[idx].get()
            val q = if (open) ws!!.queueSize() else 0L
            LaneStatusSnapshot(
                laneIndex = idx,
                open = open,
                queueBytes = q,
                totalSentBytes = laneSentBytes[idx].get(),
                congested = q >= HIGH_WATER_PER_LANE
            )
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
                    laneSentBytes[idx].addAndGet(payload.size.toLong())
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
                laneSentBytes[bestIdx].addAndGet(payload.size.toLong())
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

/**
 * Receiver Producer-Consumer Pipeline:
 * - Producer (4 network lane threads -> Stage 1 lock): reorders chunks per file and coalesces
 *   into DirectByteBuffers (128MB cap, 96MB/48MB pause/resume + unconditional deadlock-breaker).
 * - Consumer (strictly 1 single dedicated storage I/O thread): sequentially writes coalesced
 *   DirectByteBuffers via StorageSafEngine.FileChannel, preserves lastModified on POSIX mode,
 *   and releases buffers back to DirectBufferPool.
 */
class ReceiverWritePipeline(
    private val safEngine: StorageSafEngine,
    private val bufferPool: DirectBufferPool,
    private val onFlowControl: (usedBytes: Long, capacityBytes: Long, paused: Boolean) -> Unit,
    private val onFilesWrittenBatch: (List<WrittenFileInfo>) -> Unit,
    private val onProgressBytes: (bytesDelta: Long, writeSpeedBps: Long, totalWritten: Long, activePath: String) -> Unit,
    private val onError: (String, String) -> Unit
) {
    companion object {
        const val WRITE_BUFFER_CAPACITY_BYTES = 128L * 1024L * 1024L
        const val WRITE_PAUSE_THRESHOLD_BYTES = 96L * 1024L * 1024L
        const val WRITE_RESUME_THRESHOLD_BYTES = 48L * 1024L * 1024L
        const val WRITE_HARD_SAFETY_CAP_BYTES = 224L * 1024L * 1024L
        const val STAGE2_MAX_QUEUED_BYTES = 32L * 1024L * 1024L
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
        var sourceHash: String?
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
    private val writePaused = AtomicBoolean(false)
    private val writerWaitingForStreamChunk = AtomicBoolean(false)

    private val stage2Queue = LinkedBlockingQueue<WriteJob>()
    private val writerExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-SingleWriter").apply { isDaemon = true }
    }
    private val running = AtomicBoolean(true)
    private val totalWrittenBytes = AtomicLong(0L)
    private val windowStartMs = AtomicLong(System.currentTimeMillis())
    private val windowBytes = AtomicLong(0L)
    private val pendingBatchLock = Any()
    private val pendingWrittenBatch = ArrayList<WrittenFileInfo>(32)
    private var lastWrittenBatchFlushMs = 0L
    private var lastFlowEmitMs = 0L

    @Volatile
    private var activeTransferId: String = ""

    init {
        writerExecutor.execute { runWriterLoop() }
    }

    fun startTransfer(transferId: String) {
        bufferPool.prewarm(1024 * 1024, 12)
        reset(transferId)
    }

    fun reset(newTransferId: String = "") {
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
        stage2InFlightBytes.set(0L)
        totalWrittenBytes.set(0L)
        windowStartMs.set(System.currentTimeMillis())
        windowBytes.set(0L)
        emitFlowControl(force = true)
    }

    fun ingestFrame(frameBytes: ByteArray) {
        val frames: List<DecodedChunkFrame> = SyncBinaryCodec.decodeBinaryFrame(frameBytes, bufferPool)
        if (frames.isEmpty()) return

        synchronized(stage1Lock) {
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
                        sourceHash = h.sourceHash
                    )
                }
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
        while (stage2InFlightBytes.get() < STAGE2_MAX_QUEUED_BYTES) {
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
                while (completeIter.hasNext() && stage2InFlightBytes.get() < STAGE2_MAX_QUEUED_BYTES) {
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
        val deadlockNeedsChunk = synchronized(stage1Lock) { hasDeadlockRiskLocked() }

        val nextPaused = when {
            deadlockNeedsChunk && used < WRITE_HARD_SAFETY_CAP_BYTES * 2 -> false
            !prev && used >= WRITE_PAUSE_THRESHOLD_BYTES -> true
            prev && used <= WRITE_RESUME_THRESHOLD_BYTES -> false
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

    private fun runWriterLoop() {
        var openStreamHandle: AutoCloseable? = null
        var openStreamChannel: FileChannel? = null
        var openStreamKey: String? = null

        try {
            while (running.get()) {
                val job = stage2Queue.poll(60, TimeUnit.MILLISECONDS)
                if (job == null) {
                    flushPendingWrittenBatch()
                    continue
                }
                when (job) {
                    is WriteJob.CompleteFile -> {
                        try {
                            val (handle, channel) = safEngine.openWriteChannel(job.relativePath)
                            handle.use {
                                while (job.buffer.buffer.hasRemaining()) {
                                    channel.write(job.buffer.buffer)
                                }
                            }
                            val effectiveMtime = safEngine.preserveLastModified(job.relativePath, job.lastModified)
                            recordWrittenBytes(job.totalBytes, job.relativePath)
                            queueWrittenInfo(
                                WrittenFileInfo(
                                    transferId = job.transferId,
                                    relativePath = job.relativePath,
                                    destSize = job.totalBytes,
                                    destLastModified = effectiveMtime,
                                    sourceHash = job.sourceHash
                                ),
                                flushNow = stage2Queue.isEmpty()
                            )
                        } catch (t: Throwable) {
                            onError(job.relativePath, t.message ?: "書き込み失敗")
                        } finally {
                            job.buffer.release()
                            stage2InFlightBytes.addAndGet(-job.totalBytes)
                        }
                    }

                    is WriteJob.StreamStart -> {
                        openStreamHandle?.close()
                        openStreamHandle = null
                        openStreamChannel = null
                        openStreamKey = null
                        try {
                            val (h, ch) = safEngine.openWriteChannel(job.relativePath)
                            openStreamHandle = h
                            openStreamChannel = ch
                            openStreamKey = job.fileKey
                        } catch (t: Throwable) {
                            onError(job.relativePath, t.message ?: "ストリーム作成失敗")
                        }
                    }

                    is WriteJob.StreamBlock -> {
                        try {
                            val ch = if (openStreamKey == job.fileKey) openStreamChannel else null
                            if (ch != null) {
                                while (job.buffer.buffer.hasRemaining()) {
                                    ch.write(job.buffer.buffer)
                                }
                            }
                            recordWrittenBytes(job.blockBytes, job.relativePath)
                            if (job.isLast) {
                                openStreamHandle?.close()
                                openStreamHandle = null
                                openStreamChannel = null
                                openStreamKey = null
                                writerWaitingForStreamChunk.set(false)
                                val effectiveMtime = safEngine.preserveLastModified(job.relativePath, job.lastModified)
                                queueWrittenInfo(
                                    WrittenFileInfo(
                                        transferId = job.transferId,
                                        relativePath = job.relativePath,
                                        destSize = job.totalFileSize,
                                        destLastModified = effectiveMtime,
                                        sourceHash = job.sourceHash
                                    ),
                                    flushNow = true
                                )
                            } else {
                                writerWaitingForStreamChunk.set(stage2Queue.isEmpty())
                            }
                        } catch (t: Throwable) {
                            openStreamHandle?.close()
                            openStreamHandle = null
                            openStreamChannel = null
                            openStreamKey = null
                            onError(job.relativePath, t.message ?: "ブロック書き込み失敗")
                        } finally {
                            job.buffer.release()
                            stage2InFlightBytes.addAndGet(-job.blockBytes)
                        }
                    }
                }

                synchronized(stage1Lock) {
                    pumpStage1ToStage2Locked()
                }
                emitFlowControl(force = stage2Queue.isEmpty())
            }
        } finally {
            flushPendingWrittenBatch()
            openStreamHandle?.close()
        }
    }

    private fun recordWrittenBytes(delta: Long, activePath: String) {
        val total = totalWrittenBytes.addAndGet(delta)
        val wBytes = windowBytes.addAndGet(delta)
        val now = System.currentTimeMillis()
        val elapsed = (now - windowStartMs.get()).coerceAtLeast(100L)
        val bps = (wBytes * 1000L) / elapsed
        if (elapsed >= 2000L) {
            windowStartMs.set(now)
            windowBytes.set(0L)
        }
        onProgressBytes(delta, bps, total, activePath)
    }

    fun shutdown() {
        running.set(false)
        reset("")
        writerExecutor.shutdownNow()
    }
}

/**
 * Multi-Worker Sender Producer-Consumer Pipeline:
 * - Producers (3 concurrent storage reader + SHA-256 workers): read files directly into
 *   PooledDirectBuffers (ByteBuffer.allocateDirect) using UFS / POSIX queue concurrency,
 *   batching small files (<= 128 KB) into SBAT frames and streaming large files in 1 MB chunks,
 *   and reporting true storage read throughput separately from network throughput.
 * - Consumers (4 network lane worker threads): pull frames from bounded readQueue and send across
 *   the 4 WebSocket data lanes with congestion backpressure & remote writePaused support.
 */
class SenderReadPipeline(
    private val safEngine: StorageSafEngine,
    private val bufferPool: DirectBufferPool,
    private val laneManager: DataLaneManager,
    private val onProgress: (deltaBytes: Long, netSendBps: Long, readBps: Long, readQueueBytes: Long, currentFile: String) -> Unit,
    private val onHashComputed: (relPath: String, sha256: String) -> Unit,
    private val onError: (String, String) -> Unit,
    private val onAllEnqueued: () -> Unit
) {
    companion object {
        const val READER_WORKERS = 3
        const val CHUNK_SIZE_BYTES = 1024 * 1024 // 1 MB chunks
        const val SMALL_FILE_BATCH_THRESHOLD = 128 * 1024
        const val MAX_BATCH_ITEMS = 16
        const val MAX_BATCH_BYTES = 512 * 1024
        const val MAX_QUEUED_READ_BYTES = 64L * 1024L * 1024L
    }

    private class OutboundJob(
        val items: List<Pair<ChunkHeader, PooledDirectBuffer>>,
        val byteLen: Int
    ) {
        fun releaseAll() {
            for ((_, buf) in items) buf.release()
        }
    }

    private val readerExecutor = Executors.newFixedThreadPool(READER_WORKERS) { r ->
        Thread(r, "SyncBridge-Reader").apply { isDaemon = true }
    }
    private val senderExecutor = Executors.newFixedThreadPool(DataLaneManager.LANE_COUNT) { r ->
        Thread(r, "SyncBridge-NetLane").apply { isDaemon = true }
    }

    private val queue = LinkedBlockingQueue<OutboundJob>()
    private val queuedReadBytes = AtomicLong(0L)
    private val remotePaused = AtomicBoolean(false)
    private val cancelled = AtomicBoolean(false)
    private val readerFinished = AtomicBoolean(false)
    private val readWindowStartMs = AtomicLong(System.currentTimeMillis())
    private val readWindowBytes = AtomicLong(0L)
    private val currentReadBps = AtomicLong(0L)

    fun setRemotePaused(paused: Boolean) {
        remotePaused.set(paused)
    }

    fun getQueuedReadBytes(): Long = queuedReadBytes.get()

    fun startSending(transferId: String, files: List<FileEntryMeta>) {
        cancel()
        bufferPool.prewarm(1024 * 1024, 12)
        cancelled.set(false)
        readerFinished.set(false)
        remotePaused.set(false)
        readWindowStartMs.set(System.currentTimeMillis())
        readWindowBytes.set(0L)
        currentReadBps.set(0L)

        val nextIndex = AtomicInteger(0)
        val workerCount = files.size.coerceIn(1, READER_WORKERS)
        val readerRemaining = AtomicInteger(workerCount)

        for (w in 0 until workerCount) {
            readerExecutor.execute {
                try {
                    runReaderWorkerLoop(transferId, files, nextIndex)
                } finally {
                    if (readerRemaining.decrementAndGet() == 0) {
                        readerFinished.set(true)
                    }
                }
            }
        }

        val latchCounter = AtomicInteger(DataLaneManager.LANE_COUNT)
        for (laneIdx in 0 until DataLaneManager.LANE_COUNT) {
            senderExecutor.execute {
                try {
                    runSenderLaneLoop(laneIdx)
                } finally {
                    if (latchCounter.decrementAndGet() == 0 && !cancelled.get()) {
                        onAllEnqueued()
                    }
                }
            }
        }
    }

    private fun recordStorageReadBytes(bytes: Long) {
        if (bytes <= 0L) return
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

    private fun runReaderWorkerLoop(
        transferId: String,
        files: List<FileEntryMeta>,
        nextIndex: AtomicInteger
    ) {
        val batchAccum = ArrayList<Pair<ChunkHeader, PooledDirectBuffer>>(MAX_BATCH_ITEMS)
        var batchBytes = 0

        fun flushBatch() {
            if (batchAccum.isEmpty()) return
            enqueueBounded(OutboundJob(batchAccum.toList(), batchBytes))
            batchAccum.clear()
            batchBytes = 0
        }

        try {
            while (!cancelled.get()) {
                val idx = nextIndex.getAndIncrement()
                if (idx >= files.size) break
                val meta = files[idx]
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

                    val digest = MessageDigest.getInstance("SHA-256")
                    digest.update(direct.slice())
                    val sha = digest.digest().joinToString("") { b -> "%02x".format(b) }
                    onHashComputed(meta.relativePath, sha)

                    val hdr = ChunkHeader(
                        transferId = transferId,
                        relativePath = meta.relativePath,
                        chunkIndex = 0,
                        totalChunks = 1,
                        totalSize = totalSize,
                        lastModified = meta.lastModified,
                        sourceHash = sha,
                        isLastChunk = true
                    )
                    batchAccum.add(hdr to pooled)
                    batchBytes += readTotal

                    if (batchAccum.size >= MAX_BATCH_ITEMS || batchBytes >= MAX_BATCH_BYTES) {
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
                        digest.update(direct.slice())

                        val isLast = chunkIndex == totalChunks - 1
                        val computedHash = if (isLast) {
                            digest.digest().joinToString("") { b -> "%02x".format(b) }.also {
                                onHashComputed(meta.relativePath, it)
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
            }
            flushBatch()
        } catch (t: Throwable) {
            for ((_, b) in batchAccum) b.release()
            batchAccum.clear()
            onError("", t.message ?: "送信元読み取りエラー")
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

        while (!cancelled.get()) {
            if (remotePaused.get()) {
                Thread.sleep(20)
                continue
            }
            val job = queue.poll(30, TimeUnit.MILLISECONDS)
            if (job == null) {
                if (readerFinished.get() && queue.isEmpty()) {
                    break
                }
                continue
            }
            try {
                val frame = SyncBinaryCodec.encodeBatch(job.items.map { it.first to it.second.buffer })
                while (!cancelled.get()) {
                    if (remotePaused.get()) {
                        Thread.sleep(20)
                        continue
                    }
                    if (laneManager.sendOnBestLane(frame, laneIdx)) {
                        winBytes += job.byteLen
                        val now = System.currentTimeMillis()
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
                    Thread.sleep(10)
                }
            } finally {
                queuedReadBytes.addAndGet(-job.byteLen.toLong())
                job.releaseAll()
            }
        }
    }

    fun cancel() {
        cancelled.set(true)
        val leftover = ArrayList<OutboundJob>()
        queue.drainTo(leftover)
        for (j in leftover) j.releaseAll()
        queuedReadBytes.set(0L)
    }

    fun shutdown() {
        cancel()
        readerExecutor.shutdownNow()
        senderExecutor.shutdownNow()
    }
}
