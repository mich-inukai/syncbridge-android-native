package com.syncbridge.nativeapp.protocol

import com.syncbridge.nativeapp.pipeline.DirectBufferPool
import com.syncbridge.nativeapp.pipeline.PooledDirectBuffer
import org.json.JSONObject
import java.nio.ByteBuffer
import java.nio.ByteOrder

enum class DeviceRole(val wireValue: String) {
    SENDER("sender"),
    RECEIVER("receiver");

    fun toggled(): DeviceRole = if (this == SENDER) RECEIVER else SENDER

    companion object {
        fun fromWire(value: String?): DeviceRole =
            if (value == "receiver") RECEIVER else SENDER
    }
}

enum class DiffStatus(val labelJa: String) {
    NEW("新規コピー"),
    UPDATED("差分更新"),
    UNCHANGED("スキップ"),
    DELETED("削除対象")
}

data class FileEntryMeta(
    val relativePath: String,
    val size: Long,
    val lastModified: Long,
    val hash: String? = null
)

data class ManifestEntry(
    val relativePath: String,
    val sourceSize: Long,
    val sourceLastModified: Long,
    val sourceHash: String? = null,
    val destSize: Long,
    val destLastModifiedAtBackup: Long,
    val backedUpAt: Long
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("relativePath", relativePath)
        put("sourceSize", sourceSize)
        put("sourceLastModified", sourceLastModified)
        if (!sourceHash.isNullOrEmpty()) put("sourceHash", sourceHash)
        put("destSize", destSize)
        put("destLastModifiedAtBackup", destLastModifiedAtBackup)
        put("backedUpAt", backedUpAt)
    }

    companion object {
        fun fromJson(obj: JSONObject): ManifestEntry = ManifestEntry(
            relativePath = obj.optString("relativePath", ""),
            sourceSize = obj.optLong("sourceSize", 0L),
            sourceLastModified = obj.optLong("sourceLastModified", 0L),
            sourceHash = obj.optString("sourceHash", "").takeIf { it.isNotEmpty() },
            destSize = obj.optLong("destSize", 0L),
            destLastModifiedAtBackup = obj.optLong("destLastModifiedAtBackup", 0L),
            backedUpAt = obj.optLong("backedUpAt", 0L)
        )
    }
}

data class PeerInfo(
    val id: String,
    val deviceId: String?,
    val role: DeviceRole,
    val deviceName: String,
    val folderName: String?,
    val storageMode: String?,
    val ready: Boolean,
    val fileCount: Int?,
    val totalBytes: Long?,
    val busy: Boolean
) {
    companion object {
        fun fromJson(obj: JSONObject): PeerInfo = PeerInfo(
            id = obj.optString("id", ""),
            deviceId = obj.optString("deviceId", "").takeIf { it.isNotEmpty() },
            role = DeviceRole.fromWire(obj.optString("role", "sender")),
            deviceName = obj.optString("deviceName", "device"),
            folderName = obj.optString("folderName", "").takeIf { it.isNotEmpty() },
            storageMode = obj.optString("storageMode", "").takeIf { it.isNotEmpty() },
            ready = obj.optBoolean("ready", false),
            fileCount = if (obj.has("fileCount") && !obj.isNull("fileCount")) obj.optInt("fileCount") else null,
            totalBytes = if (obj.has("totalBytes") && !obj.isNull("totalBytes")) obj.optLong("totalBytes") else null,
            busy = obj.optBoolean("busy", false)
        )
    }
}

data class SyncOptions(
    val deleteRemoved: Boolean = false,
    val verifyHashOnMtimeMismatch: Boolean = true,
    val skipHiddenFiles: Boolean = true
)

data class SyncScope(
    val selectedFolderPaths: List<String>,
    val targetDestPrefix: String = ""
)

data class DiffItem(
    val relativePath: String,
    val destRelativePath: String,
    val status: DiffStatus,
    val sourceSize: Long,
    val sourceLastModified: Long,
    val destSize: Long? = null,
    val sourceHash: String? = null,
    val reason: String
)

data class DiffSummary(
    val totalSourceFiles: Int,
    val totalSourceBytes: Long,
    val newCount: Int,
    val updatedCount: Int,
    val unchangedCount: Int,
    val deletedCount: Int,
    val transferFileCount: Int,
    val bytesToTransfer: Long,
    val bytesSaved: Long,
    val items: List<DiffItem>
)

data class SavedFolderProfile(
    val id: String,
    val role: DeviceRole,
    val folderName: String,
    val treeUriString: String,
    val lastSyncAt: Long,
    val lastFileCount: Int,
    val lastTotalBytes: Long
)

data class CoupledDeviceEntry(
    val selfDeviceName: String,
    val partnerDeviceName: String,
    val coupledAt: Long
)

data class SyncRecord(
    val id: String,
    val role: DeviceRole,
    val folderName: String,
    val peerName: String,
    val startedAt: Long,
    val completedAt: Long,
    val totalFilesScanned: Int,
    val copiedFiles: Int,
    val skippedFiles: Int,
    val deletedFiles: Int,
    val bytesTransferred: Long,
    val bytesSaved: Long,
    val status: String,
    val errorMessage: String? = null
)

data class CopyResultSummary(
    val status: String,
    val folderName: String,
    val peerName: String,
    val durationMs: Long,
    val totalFilesScanned: Int,
    val copiedFiles: Int,
    val skippedFiles: Int,
    val deletedFiles: Int,
    val failedFiles: Int,
    val verifiedFiles: Int,
    val bytesTransferred: Long,
    val bytesSaved: Long
)

enum class LogLevel { INFO, WARN, ERROR, SUCCESS }

data class DiagnosticLogEntry(
    val id: String,
    val timestamp: Long,
    val level: LogLevel,
    val category: String,
    val message: String,
    val detail: String? = null
)

data class FolderSummaryNode(
    val name: String,
    val path: String,
    val fileCount: Int,
    val totalBytes: Long,
    val depth: Int
)

data class ChunkHeader(
    val transferId: String,
    val relativePath: String,
    val chunkIndex: Int,
    val totalChunks: Int,
    val totalSize: Long,
    val lastModified: Long,
    val sourceHash: String? = null,
    val isLastChunk: Boolean
) {
    fun toJsonBytes(): ByteArray {
        val obj = JSONObject().apply {
            put("type", "file:chunk")
            put("transferId", transferId)
            put("relativePath", relativePath)
            put("chunkIndex", chunkIndex)
            put("totalChunks", totalChunks)
            put("totalSize", totalSize)
            put("lastModified", lastModified)
            if (!sourceHash.isNullOrEmpty()) put("sourceHash", sourceHash)
            put("isLastChunk", isLastChunk)
        }
        return obj.toString().toByteArray(Charsets.UTF_8)
    }

    companion object {
        fun fromJson(obj: JSONObject): ChunkHeader = ChunkHeader(
            transferId = obj.optString("transferId", ""),
            relativePath = obj.optString("relativePath", ""),
            chunkIndex = obj.optInt("chunkIndex", 0),
            totalChunks = obj.optInt("totalChunks", 1),
            totalSize = obj.optLong("totalSize", 0L),
            lastModified = obj.optLong("lastModified", 0L),
            sourceHash = obj.optString("sourceHash", "").takeIf { it.isNotEmpty() },
            isLastChunk = obj.optBoolean("isLastChunk", false)
        )
    }
}

data class DecodedChunkFrame(
    val header: ChunkHeader,
    val pooledBuffer: PooledDirectBuffer
)

object SyncBinaryCodec {
    const val BATCH_MAGIC: Int = 0x53424154 // 'SBAT'

    fun encodeSingleChunk(
        header: ChunkHeader,
        payload: ByteBuffer
    ): ByteArray {
        val headerBytes = header.toJsonBytes()
        val payloadRemaining = payload.remaining()
        val totalLen = 4 + headerBytes.size + payloadRemaining
        val out = ByteArray(totalLen)
        val wrapper = ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN)
        wrapper.putInt(headerBytes.size)
        wrapper.put(headerBytes)
        val dup = payload.slice()
        wrapper.put(dup)
        return out
    }

    fun encodeBatch(items: List<Pair<ChunkHeader, ByteBuffer>>): ByteArray {
        if (items.size == 1) {
            return encodeSingleChunk(items[0].first, items[0].second)
        }
        val headers = ArrayList<ByteArray>(items.size)
        var totalLen = 8
        for ((hdr, buf) in items) {
            val hBytes = hdr.toJsonBytes()
            headers.add(hBytes)
            totalLen += 4 + hBytes.size + 4 + buf.remaining()
        }
        val out = ByteArray(totalLen)
        val wrapper = ByteBuffer.wrap(out).order(ByteOrder.BIG_ENDIAN)
        wrapper.putInt(BATCH_MAGIC)
        wrapper.putInt(items.size)
        for (i in items.indices) {
            val hBytes = headers[i]
            val payloadDup = items[i].second.slice()
            val payloadLen = payloadDup.remaining()
            wrapper.putInt(hBytes.size)
            wrapper.put(hBytes)
            wrapper.putInt(payloadLen)
            if (payloadLen > 0) {
                wrapper.put(payloadDup)
            }
        }
        return out
    }

    fun decodeBinaryFrame(
        frameBytes: ByteArray,
        pool: DirectBufferPool
    ): List<DecodedChunkFrame> {
        if (frameBytes.size < 4) return emptyList()
        val buf = ByteBuffer.wrap(frameBytes).order(ByteOrder.BIG_ENDIAN)
        if (frameBytes.size >= 8 && buf.getInt(0) == BATCH_MAGIC) {
            buf.position(4)
            val count = buf.int
            val list = ArrayList<DecodedChunkFrame>(count.coerceIn(0, 256))
            for (i in 0 until count) {
                if (buf.remaining() < 4) break
                val headerLen = buf.int
                if (headerLen <= 0 || buf.remaining() < headerLen + 4) break
                val hBytes = ByteArray(headerLen)
                buf.get(hBytes)
                val header = ChunkHeader.fromJson(JSONObject(String(hBytes, Charsets.UTF_8)))
                val payloadLen = buf.int
                if (payloadLen < 0 || buf.remaining() < payloadLen) break
                val pooled = pool.acquire(payloadLen.coerceAtLeast(1))
                val direct = pooled.buffer
                direct.clear()
                if (payloadLen > 0) {
                    val slice = buf.slice()
                    slice.limit(payloadLen)
                    direct.put(slice)
                    buf.position(buf.position() + payloadLen)
                }
                direct.flip()
                list.add(DecodedChunkFrame(header, pooled))
            }
            return list
        }

        val headerLen = buf.int
        if (headerLen <= 0 || buf.remaining() < headerLen) return emptyList()
        val hBytes = ByteArray(headerLen)
        buf.get(hBytes)
        val header = ChunkHeader.fromJson(JSONObject(String(hBytes, Charsets.UTF_8)))
        val payloadLen = buf.remaining()
        val pooled = pool.acquire(payloadLen.coerceAtLeast(1))
        val direct = pooled.buffer
        direct.clear()
        if (payloadLen > 0) {
            direct.put(buf)
        }
        direct.flip()
        return listOf(DecodedChunkFrame(header, pooled))
    }
}
