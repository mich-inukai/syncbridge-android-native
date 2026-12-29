package com.syncbridge.nativeapp.sync

import android.content.ContentValues
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.os.PowerManager
import android.provider.DocumentsContract
import android.provider.MediaStore
import android.provider.Settings
import com.syncbridge.nativeapp.p2p.P2pLanNode
import com.syncbridge.nativeapp.pipeline.DataLaneManager
import com.syncbridge.nativeapp.pipeline.DirectBufferPool
import com.syncbridge.nativeapp.pipeline.InternalStagingManager
import com.syncbridge.nativeapp.pipeline.LaneStatusSnapshot
import com.syncbridge.nativeapp.pipeline.LocalDualFilerOps
import com.syncbridge.nativeapp.pipeline.ReceiverWritePipeline
import com.syncbridge.nativeapp.pipeline.SenderReadPipeline
import com.syncbridge.nativeapp.pipeline.StagingStatusSnapshot
import com.syncbridge.nativeapp.pipeline.StorageSafEngine
import com.syncbridge.nativeapp.pipeline.StorageVolumeBrowser
import com.syncbridge.nativeapp.protocol.CopyResultSummary
import com.syncbridge.nativeapp.protocol.CoupledDeviceEntry
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.DiagnosticLogEntry
import com.syncbridge.nativeapp.protocol.DiffStatus
import com.syncbridge.nativeapp.protocol.DiffSummary
import com.syncbridge.nativeapp.protocol.DuplicateFileEntry
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.FolderSummaryNode
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.protocol.ManifestEntry
import com.syncbridge.nativeapp.protocol.PeerInfo
import com.syncbridge.nativeapp.protocol.PeerPhaseInfo
import com.syncbridge.nativeapp.protocol.PeerTransport
import com.syncbridge.nativeapp.protocol.ReceiverDuplicateEntry
import com.syncbridge.nativeapp.protocol.ReceiverDuplicateGroup
import com.syncbridge.nativeapp.protocol.SavedFolderProfile
import com.syncbridge.nativeapp.protocol.SenderDuplicateCandidate
import com.syncbridge.nativeapp.protocol.SenderDuplicateGroup
import com.syncbridge.nativeapp.protocol.StagingMode
import com.syncbridge.nativeapp.protocol.StartupStoragePermissionRecord
import com.syncbridge.nativeapp.protocol.StorageIoMode
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncRecord
import com.syncbridge.nativeapp.protocol.SyncScope
import com.syncbridge.nativeapp.protocol.TransferStatPoint
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONArray
import org.json.JSONObject
import java.io.OutputStream
import java.net.URLConnection
import java.nio.ByteBuffer
import java.text.SimpleDateFormat
import java.util.Collections
import java.util.Date
import java.util.Locale
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

data class SyncUiState(
    val serverUrl: String = "",
    val relayEnabled: Boolean = false,
    val deviceName: String = "",
    val role: DeviceRole = DeviceRole.RECEIVER,
    val wsConnected: Boolean = false,
    val p2pActive: Boolean = false,
    val p2pAddress: String = "",
    val transportMode: PeerTransport? = null,
    val ioMode: StorageIoMode? = null,
    val hasAllFilesAccess: Boolean = false,
    val autoCoupleEnabled: Boolean = true,
    val sessionId: String? = null,
    val partnerPeer: PeerInfo? = null,
    val discoveredPeers: List<PeerInfo> = emptyList(),
    val incomingRequestId: String? = null,
    val incomingFromPeer: PeerInfo? = null,
    val outgoingRequestId: String? = null,
    val outgoingTargetPeer: PeerInfo? = null,
    val outgoingTargetName: String? = null,
    val pairError: String? = null,
    val folderName: String = "",
    val activeProfileId: String? = null,
    val remoteFolderName: String = "",
    val remoteSavedFolders: List<String> = emptyList(),
    val scannedCount: Int = 0,
    val scannedTotalBytes: Long = 0L,
    val isScanning: Boolean = false,
    val scanDone: Boolean = false,
    val scanTotalEstimate: Int? = null,
    val folderError: String? = null,
    val autoSyncSuppressed: Boolean = false,
    val localFilesVersion: Int = 0,
    val remoteFilesVersion: Int = 0,
    val isBusy: Boolean = false,
    val progressPhase: String = "idle",
    val phase: String = "待機中",
    val activeFilePath: String = "",
    val localActivePaths: List<String> = emptyList(),
    val remoteActivePaths: List<String> = emptyList(),
    val remotePhase: PeerPhaseInfo? = null,
    val totalFilesToCopy: Int = 0,
    val candidateFiles: Int = 0,
    val completedFiles: Int = 0,
    val skippedFiles: Int = 0,
    val failedFiles: Int = 0,
    val hashMismatchRetryCount: Int = 0,
    val transferredBytes: Long = 0L,
    val totalBytesToCopy: Long = 0L,
    val transferStartedAtMs: Long = 0L,
    val transferElapsedMs: Long = 0L,
    val speedBps: Long = 0L,
    val readSpeedBps: Long = 0L,
    val writeSpeedBps: Long = 0L,
    val readQueueBytes: Long = 0L,
    val writePaused: Boolean = false,
    val bufferUsedBytes: Long = 0L,
    val bufferCapacityBytes: Long = ReceiverWritePipeline.WRITE_BUFFER_CAPACITY_BYTES,
    val bufferHitRatePct: Int = 0,
    val laneSnapshots: List<LaneStatusSnapshot> = emptyList(),
    val transferStats: List<TransferStatPoint> = emptyList(),
    val options: SyncOptions = SyncOptions(),
    val diffSummary: DiffSummary? = null,
    val localFolders: List<FolderSummaryNode> = emptyList(),
    val remoteFolders: List<FolderSummaryNode> = emptyList(),
    val selectedFolderPaths: Set<String> = emptySet(),
    val savedProfiles: List<SavedFolderProfile> = emptyList(),
    val pendingRestoreProfile: SavedFolderProfile? = null,
    val coupledDevices: List<CoupledDeviceEntry> = emptyList(),
    val syncHistory: List<SyncRecord> = emptyList(),
    val copyResult: CopyResultSummary? = null,
    val startupPermRecord: StartupStoragePermissionRecord? = null,
    val startupPermDialogNeeded: Boolean = false,
    val senderDuplicateGroups: List<SenderDuplicateGroup> = emptyList(),
    val receiverDuplicateGroups: List<ReceiverDuplicateGroup> = emptyList(),
    val batteryOptimizationIgnored: Boolean = false,
    val isExternalSdDest: Boolean = false,
    val stagingActive: Boolean = false,
    val stagingPhase: String = "idle",
    val stagingTotalFiles: Int = 0,
    val stagingCommittedFiles: Int = 0,
    val stagingVerifiedFiles: Int = 0,
    val stagingFailedFiles: Int = 0,
    val stagingPendingFiles: Int = 0,
    val stagingUsedBytes: Long = 0L,
    val stagingQuotaBytes: Long = 0L,
    val internalFreeBytes: Long = 0L,
    val stagingCommitSpeedBps: Long = 0L,
    val stagingActivePath: String = "",
    val localDedupeScanning: Boolean = false,
    val localDedupeDeleting: Boolean = false,
    val localDedupeProgress: String = "",
    val localDedupeClustersJson: String = "[]",
    val localDedupeLastReportJson: String? = null,
    val localDedupeRevision: Int = 0,
    val localHashCacheCount: Int = 0,
    val secondaryFolderName: String = "",
    val secondaryProfileId: String? = null,
    val secondaryScannedCount: Int = 0,
    val secondaryScannedTotalBytes: Long = 0L,
    val secondaryScanning: Boolean = false,
    val secondaryFilesVersion: Int = 0,
    val localEmptyDirs: List<String> = emptyList(),
    val secondaryEmptyDirs: List<String> = emptyList(),
    val remoteEmptyDirs: List<String> = emptyList(),
    val localOpActive: Boolean = false,
    val localOpMessage: String = "",
    val localOpDone: Int = 0,
    val localOpTotal: Int = 0,
    val configFilePath: String = "",
    val logs: List<DiagnosticLogEntry> = emptyList()
)

private enum class ActiveControlTransport {
    NONE,
    RELAY,
    P2P_HOST,
    P2P_CLIENT
}

/**
 * Full SyncBridge Android Native Engine:
 * - P2P-first LAN discovery & 2-lane shared direct transport (NsdManager + UDP broadcast/multicast +
 *   embedded RFC 6455 WebSocket server). No relay server required for device-to-device P2P.
 * - Optional Relay Server mode for connecting with SyncBridge Web or across WAN.
 * - Dual storage I/O engine: direct POSIX File/FileChannel when All-Files permission is granted,
 *   with automatic fast DocumentsContract/ParcelFileDescriptor SAF fallback.
 * - Multi-worker parallel storage reader + independent TX/RX SHA-256 threads overlapping I/O wait
 *   gaps + real-time telemetry.
 * - Full JSON snapshot + paginated file slice bridge for 1:1 WebView UI parity.
 */
class SyncBridgeEngine(private val appContext: Context) {
    @Volatile
    var onRuleTreeEvent: ((String) -> Unit)? = null
    private val persistence = LocalPersistence(appContext)
    private val hashCacheDb = SyncHashCacheDb(appContext)
    private val coroutineErrorHandler = CoroutineExceptionHandler { _, t ->
        appendLog(
            LogLevel.WARN,
            "sync",
            "バックグラウンド処理例外を回避しました: ${t.message ?: t.javaClass.simpleName}"
        )
    }
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO + coroutineErrorHandler)
    private val scanExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-SafScanner").apply { isDaemon = true }
    }
    private val logPersistExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-LogPersist").apply { isDaemon = true }
    }
    private val logLock = Any()
    @Volatile
    private var lastInfoLogPersistMs = 0L
    @Volatile
    private var lastFullLogPersistMs = 0L

    private val httpClient = OkHttpClient.Builder()
        .pingInterval(15, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .build()

    private val directPool = DirectBufferPool(maxPooledBytes = 64L * 1024L * 1024L)
    private data class PendingHashUpsertKey(
        val role: DeviceRole,
        val rootFolder: String,
        val rootFolderName: String
    )
    private val hashCacheQueueLock = Any()
    private val pendingHashUpserts = LinkedHashMap<PendingHashUpsertKey, LinkedHashMap<String, HashCacheEntryInput>>()
    private val pendingHashDeletes = LinkedHashMap<Pair<DeviceRole, String>, LinkedHashSet<String>>()
    private val hashCacheFlushScheduled = AtomicBoolean(false)
    private val deviceId = persistence.getDeviceId()
    private val tabId = UUID.randomUUID().toString()

    private var controlWs: WebSocket? = null
    private var p2pControlWs: WebSocket? = null
    @Volatile
    private var safEngine: StorageSafEngine? = null
    @Volatile
    private var secondarySafEngine: StorageSafEngine? = null
    @Volatile
    private var secondaryTreeUri: Uri? = null
    private val secondaryScanGen = AtomicInteger(0)
    @Volatile
    private var secondaryFiles: List<FileEntryMeta> = emptyList()
    private val secondaryFilesByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val secondaryVersionGen = AtomicInteger(0)
    private val localEmptyDirSet = ConcurrentHashMap.newKeySet<String>()
    private val secondaryEmptyDirSet = ConcurrentHashMap.newKeySet<String>()
    private val remoteEmptyDirSet = ConcurrentHashMap.newKeySet<String>()
    private var localOpJob: Job? = null
    private val localOpCancelled = AtomicBoolean(false)
    private var rxPipeline: ReceiverWritePipeline? = null
    private var txPipeline: SenderReadPipeline? = null
    private val pipelineLock = Any()
    @Volatile
    private var lastVerifyProgressAtMs: Long = 0L
    @Volatile
    private var activeTransferUsedStaging: Boolean = false
    private var manualDedupeJob: Job? = null
    private val localDedupeLock = Any()
    private var lastLocalDedupeClusters: List<JSONObject> = emptyList()
    private var lastLocalDedupeStats: IntArray = intArrayOf(0, 0, 0, 0) // scanned, candidates, cacheHits, hashed

    private val stagingManager: InternalStagingManager by lazy {
        InternalStagingManager(
            appContext = appContext,
            bufferPool = directPool,
            onStatusChanged = { snap -> applyStagingStatus(snap) },
            onFileVerified = { entry, mtime, actualHash ->
                val meta = FileEntryMeta(entry.relativePath, entry.expectedSize, mtime, actualHash)
                val prev = localFilesByPath.put(entry.relativePath, meta)
                val delta = entry.expectedSize - (prev?.size ?: 0L)
                if (delta != 0L) localTotalBytes.addAndGet(delta)
                destManifest[entry.relativePath] = ManifestEntry(
                    relativePath = entry.relativePath,
                    sourceSize = entry.expectedSize,
                    sourceLastModified = entry.lastModified,
                    sourceHash = actualHash,
                    destSize = entry.expectedSize,
                    destLastModifiedAtBackup = mtime,
                    backedUpAt = System.currentTimeMillis()
                )
                if (actualHash.isNotEmpty()) {
                    persistHashCacheEntriesAsync(
                        role = DeviceRole.RECEIVER,
                        rootFolder = entry.treeUri.ifEmpty { activeTreeUri?.toString() },
                        rootFolderName = _uiState.value.folderName,
                        entries = listOf(
                            HashCacheEntryInput(
                                relativePath = entry.relativePath,
                                size = entry.expectedSize,
                                lastModified = mtime,
                                sha256 = actualHash
                            )
                        )
                    )
                }
            },
            onFileFailed = { entry, reason ->
                receiverWrittenPaths.remove(entry.relativePath)
                destManifest.remove(entry.relativePath)
                pendingWritten.remove(entry.relativePath)
                val removed = localFilesByPath.remove(entry.relativePath)
                if (removed != null) localTotalBytes.addAndGet(-removed.size)
                deleteHashCacheEntriesAsync(
                    role = DeviceRole.RECEIVER,
                    rootFolder = entry.treeUri.ifEmpty { activeTreeUri?.toString() },
                    relativePaths = listOf(entry.relativePath)
                )
                appendLog(LogLevel.ERROR, "worker", "SD保存/検証エラー (${entry.relativePath}): $reason")
            },
            onBatchComplete = { _, _, total, verified, failed ->
                val engine = safEngine
                if (engine != null) {
                    scope.launch {
                        try {
                            flushPendingHashCacheSync()
                            engine.writeManifest(destManifest)
                        } catch (t: Throwable) {
                            appendLog(LogLevel.WARN, "sync", "マニフェスト保存警告: ${t.message}")
                        }
                    }
                }
                val snapshotFiles = localFilesByPath.values.sortedBy { it.relativePath }
                localFiles = snapshotFiles
                val finalTotal = snapshotFiles.sumOf { it.size }
                localTotalBytes.set(finalTotal)
                val ver = localVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        scannedCount = snapshotFiles.size,
                        scannedTotalBytes = finalTotal,
                        localFilesVersion = ver,
                        localFolders = DiffAndTreeEngine.buildFolderSummaries(snapshotFiles),
                        failedFiles = maxOf(it.failedFiles, failed),
                        phase = if (failed == 0) "SD保存・一括検証完了 ($verified/$total)" else "SD保存完了 (失敗 ${failed}件)"
                    )
                }
                appendLog(
                    if (failed == 0) LogLevel.SUCCESS else LogLevel.WARN,
                    "sync",
                    "バックグラウンドSD保存・全件一括SHA検証完了: 対象 ${total}件 / 検証OK ${verified}件 / 失敗 ${failed}件"
                )
                if (!_uiState.value.isBusy) {
                    SyncForegroundService.stop(appContext)
                }
            },
            onLog = { lvl, msg ->
                val mapped = when (lvl) {
                    "error" -> LogLevel.ERROR
                    "warn" -> LogLevel.WARN
                    "success" -> LogLevel.SUCCESS
                    else -> LogLevel.INFO
                }
                appendLog(mapped, "worker", msg)
            }
        )
    }

    private fun applyStagingStatus(snap: StagingStatusSnapshot) {
        _uiState.update {
            it.copy(
                stagingActive = snap.active,
                stagingPhase = snap.phase,
                stagingTotalFiles = snap.totalFiles,
                stagingCommittedFiles = snap.committedFiles,
                stagingVerifiedFiles = snap.verifiedFiles,
                stagingFailedFiles = snap.failedFiles,
                stagingPendingFiles = snap.pendingStagedFiles,
                stagingUsedBytes = snap.usedStagedBytes,
                stagingQuotaBytes = snap.effectiveQuotaBytes,
                internalFreeBytes = snap.freeInternalBytes,
                stagingCommitSpeedBps = snap.commitSpeedBps,
                stagingActivePath = snap.activePath
            )
        }
        if (snap.active && !_uiState.value.isBusy) {
            val notifText = when (snap.phase) {
                "verifying" -> "SD一括SHA検証中 (${snap.verifiedFiles}/${snap.committedFiles})"
                else -> "SDカードへ保存中 (${snap.committedFiles}/${snap.totalFiles})"
            }
            SyncForegroundService.startOrUpdate(appContext, notifText)
        }
    }

    private val scanGeneration = AtomicInteger(0)
    @Volatile
    private var duplicateScanJob: Job? = null
    @Volatile
    private var cachedPersistedReadUris: Set<String> = emptySet()
    @Volatile
    private var cachedPersistedWriteUris: Set<String> = emptySet()

    @Volatile
    private var activeControlTransport = ActiveControlTransport.NONE
    @Volatile
    private var activeP2pHostConnId: String? = null
    @Volatile
    private var activeP2pTargetHost: String? = null
    @Volatile
    private var activeP2pTargetPort: Int? = null

    private val pendingP2pRequests = ConcurrentHashMap<String, PeerInfo>()
    private val suppressedAutoPairDevices = ConcurrentHashMap.newKeySet<String>()
    private val autoVerifyAttemptedAt = ConcurrentHashMap<String, Long>()
    private val duplicateWarnedAt = ConcurrentHashMap<String, Long>()
    private val p2pPeerFirstSeenAt = ConcurrentHashMap<String, Long>()
    private val p2pSessionLock = Any()
    private val p2pClientAttemptGen = AtomicLong(0L)
    private val relayConnecting = AtomicBoolean(false)
    @Volatile
    private var lastTreeSentKey: String = ""
    @Volatile
    private var lastTreeSentAtMs: Long = 0L

    @Volatile
    private var lastRelayErrorLogAt = 0L
    @Volatile
    private var lanPeersCache: List<PeerInfo> = emptyList()
    @Volatile
    private var relayPeersCache: List<PeerInfo> = emptyList()

    private val laneManager = DataLaneManager(
        httpClient = httpClient,
        onInboundFrame = { _, frame -> rxPipeline?.ingestFrame(frame) },
        onLog = { msg -> appendLog(LogLevel.WARN, "ws", msg) }
    )

    private val p2pNode: P2pLanNode = P2pLanNode(
        appContext = appContext,
        deviceId = deviceId,
        onPeersChanged = { peers ->
            lanPeersCache = peers
            rebuildDiscoveredPeers()
        },
        onHostControlMessage = { connId, raw ->
            handleControlJson(raw, fromP2p = true, p2pConnId = connId)
        },
        onHostControlClosed = { connId ->
            handleP2pHostControlClosed(connId)
        },
        onHostDataBinary = { _, frame ->
            rxPipeline?.ingestFrame(frame)
        },
        onLog = { msg ->
            val lvl = when {
                msg.contains("エラー") || msg.contains("例外") -> LogLevel.ERROR
                msg.contains("失敗") || msg.contains("拒否") || msg.contains("切断") -> LogLevel.WARN
                else -> LogLevel.INFO
            }
            appendLog(lvl, "p2p", msg)
        }
    )

    // Pure in-memory file & manifest state (zero post-write UI storage I/O)
    @Volatile
    private var localFiles: List<FileEntryMeta> = emptyList()
    @Volatile
    private var remoteFilesList: List<FileEntryMeta> = emptyList()
    private val localFilesByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val destManifest = ConcurrentHashMap<String, ManifestEntry>()
    private val pendingWritten = ConcurrentHashMap<String, ManifestEntry>()
    private val remoteFilesByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val remoteManifest = ConcurrentHashMap<String, ManifestEntry>()
    private val computedSourceHashes = ConcurrentHashMap<String, String>()
    private val ackedPaths = ConcurrentHashMap.newKeySet<String>()
    private val receiverWrittenPaths = ConcurrentHashMap.newKeySet<String>()
    private val receiverHashMismatchRetryCount = AtomicInteger(0)
    private val txMismatchFailedPaths = ConcurrentHashMap.newKeySet<String>()
    private val destIndexWaiters = ConcurrentHashMap<String, CompletableFuture<Unit>>()
    private val destHashesWaiters = ConcurrentHashMap<String, CompletableFuture<Map<String, String>>>()
    private val verifyWaiters = ConcurrentHashMap<String, CompletableFuture<Triple<List<String>, Int, List<String>>>>()

    private val localVersionGen = AtomicInteger(0)
    private val remoteVersionGen = AtomicInteger(0)
    private val localTotalBytes = AtomicLong(0L)

    @Volatile
    private var currentTransferId: String = ""
    @Volatile
    private var activeTreeUri: Uri? = null
    @Volatile
    private var lastAutoSyncKey: String = ""
    @Volatile
    private var autoSyncSuppressed = false
    @Volatile
    private var lastTreeUiRefreshAt = 0L
    @Volatile
    private var lastPhaseBroadcastAt = 0L
    @Volatile
    private var activePlan: DiffSummary? = null
    @Volatile
    private var transferStartedAt = 0L
    @Volatile
    private var lastStatSampleSec = -1
    @Volatile
    private var readStartLogged = false
    @Volatile
    private var writeStartLogged = false
    @Volatile
    private var lastTelemetrySentAt = 0L
    @Volatile
    private var remoteLaneSnapshots: List<LaneStatusSnapshot> = emptyList()
    @Volatile
    private var lastReceiverHeartbeatAtMs: Long = 0L
    @Volatile
    private var lastStallProbeSentAtMs: Long = 0L
    @Volatile
    private var lastStallWarnLogAtMs: Long = 0L
    @Volatile
    private var lastReceiverStallLogAtMs: Long = 0L
    @Volatile
    private var stallRecoveryRounds: Int = 0
    @Volatile
    private var lastLaneReconnectAttemptAtMs: Long = 0L

    private val _uiState = MutableStateFlow(
        SyncUiState(
            serverUrl = persistence.getServerUrl(),
            relayEnabled = persistence.isRelayEnabled(),
            deviceName = persistence.getDeviceName(),
            role = persistence.getRole(),
            hasAllFilesAccess = StorageSafEngine.hasAllFilesAccess(appContext),
            autoCoupleEnabled = persistence.isAutoCoupleEnabled(),
            options = persistence.getSyncOptions(),
            savedProfiles = persistence.loadProfiles(),
            coupledDevices = persistence.loadCoupledDevices(),
            syncHistory = persistence.loadHistory(),
            batteryOptimizationIgnored = checkBatteryOptimizationIgnored(),
            configFilePath = persistence.getAppConfigFilePath(),
            logs = persistence.loadDiagnosticLogs()
        )
    )
    val uiState: StateFlow<SyncUiState> = _uiState.asStateFlow()

    init {
        p2pNode.start(buildSelfBeaconState())
        refreshP2pEndpointStatus()
        attemptInitialFolderAutoRestore()
        attemptInitialSecondaryAutoRestore()
        if (_uiState.value.relayEnabled) {
            connect(silentIfOffline = true)
        }

        scope.launch {
            var tick = 0
            while (true) {
                delay(500L)
                tick++
                val s = _uiState.value
                if (s.sessionId != null) {
                    val snaps = laneManager.getSnapshots()
                    _uiState.update {
                        val rxUsed = if (it.isBusy && it.role == DeviceRole.RECEIVER) {
                            rxPipeline?.getBufferedBytes() ?: it.bufferUsedBytes
                        } else {
                            it.bufferUsedBytes
                        }
                        val rxPaused = if (it.isBusy && it.role == DeviceRole.RECEIVER) {
                            rxPipeline?.isWritePaused() ?: it.writePaused
                        } else {
                            it.writePaused
                        }
                        it.copy(
                            laneSnapshots = snaps,
                            bufferUsedBytes = rxUsed,
                            writePaused = rxPaused,
                            bufferHitRatePct = directPool.hitRatePercent()
                        )
                    }
                    if (s.isBusy && s.role == DeviceRole.SENDER) {
                        emitSenderTelemetry(force = false)
                    }
                }
                if (s.isBusy && transferStartedAt > 0L) {
                    val elapsedMs = (System.currentTimeMillis() - transferStartedAt).coerceAtLeast(0L)
                    val elapsedSec = (elapsedMs / 1000L).toInt()
                    _uiState.update { it.copy(transferElapsedMs = elapsedMs) }
                    if (elapsedSec >= 2 && (lastStatSampleSec < 0 || elapsedSec - lastStatSampleSec >= 2)) {
                        appendTransferStatSample(elapsedSec)
                    }
                }
                if (tick % 4 == 0 && s.isBusy && s.sessionId != null && currentTransferId.isNotEmpty()) {
                    runTransferStallWatchdog()
                }
                if (tick % 6 == 0) {
                    refreshP2pEndpointStatus()
                    val sp = stagingManager.getSpaceSnapshot()
                    _uiState.update {
                        it.copy(
                            internalFreeBytes = sp.freeInternalBytes,
                            stagingQuotaBytes = sp.effectiveQuotaBytes,
                            stagingUsedBytes = sp.usedStagedBytes
                        )
                    }
                }
                if (tick % 20 == 0 &&
                    _uiState.value.relayEnabled &&
                    !_uiState.value.wsConnected &&
                    _uiState.value.serverUrl.startsWith("http")
                ) {
                    connect(silentIfOffline = true)
                }
            }
        }
    }

    private fun refreshPersistedUriCache() {
        try {
            val perms = appContext.contentResolver.persistedUriPermissions
            val reads = HashSet<String>(perms.size)
            val writes = HashSet<String>(perms.size)
            for (p in perms) {
                val uriStr = p.uri.toString()
                if (p.isReadPermission) reads.add(uriStr)
                if (p.isReadPermission && p.isWritePermission) writes.add(uriStr)
            }
            cachedPersistedReadUris = reads
            cachedPersistedWriteUris = writes
        } catch (_: Throwable) {
        }
    }

    private fun getPersistedTreeUriSet(role: DeviceRole = _uiState.value.role, refresh: Boolean = false): Set<String> {
        if (refresh || (cachedPersistedReadUris.isEmpty() && cachedPersistedWriteUris.isEmpty())) {
            refreshPersistedUriCache()
        }
        return if (role == DeviceRole.SENDER) cachedPersistedReadUris else cachedPersistedWriteUris
    }

    private fun attemptInitialFolderAutoRestore() {
        val state = _uiState.value
        val persistedSet = getPersistedTreeUriSet(state.role, refresh = true)
        val lastId = persistence.getLastProfileId(state.role)
        val roleProfiles = state.savedProfiles.filter { it.role == state.role }
        val preferred = roleProfiles.find { it.id == lastId } ?: roleProfiles.firstOrNull()

        if (preferred != null && persistedSet.contains(preferred.treeUriString)) {
            appendLog(LogLevel.INFO, "scan", "前回許可済みフォルダを自動復元します: ${preferred.folderName}")
            _uiState.update {
                it.copy(
                    startupPermRecord = StartupStoragePermissionRecord(
                        granted = true,
                        persistent = true,
                        storagePersisted = state.hasAllFilesAccess,
                        method = "fsa",
                        folderName = preferred.folderName,
                        role = state.role,
                        grantedAt = preferred.createdAt,
                        lastVerifiedAt = System.currentTimeMillis()
                    ),
                    startupPermDialogNeeded = false,
                    pendingRestoreProfile = null
                )
            }
            selectFolderUri(Uri.parse(preferred.treeUriString), existingProfileId = preferred.id)
            return
        }

        val needsPrompt = !persistence.isStartupPermDismissed() &&
            (!state.hasAllFilesAccess && persistedSet.isEmpty())
        _uiState.update {
            it.copy(
                pendingRestoreProfile = preferred,
                startupPermRecord = StartupStoragePermissionRecord(
                    granted = state.hasAllFilesAccess || persistedSet.isNotEmpty(),
                    persistent = persistedSet.isNotEmpty() || state.hasAllFilesAccess,
                    storagePersisted = state.hasAllFilesAccess,
                    method = "fsa",
                    folderName = preferred?.folderName,
                    role = state.role
                ),
                startupPermDialogNeeded = needsPrompt
            )
        }
    }

    private fun appendTransferStatSample(elapsedSec: Int) {
        lastStatSampleSec = elapsedSec
        _uiState.update { state ->
            val point = TransferStatPoint(
                elapsedSec = elapsedSec,
                speedBytesPerSec = if (state.writePaused) 0L else state.speedBps,
                readBytesPerSec = state.readSpeedBps,
                writeBytesPerSec = state.writeSpeedBps,
                transferredBytes = state.transferredBytes,
                timestamp = System.currentTimeMillis()
            )
            val cutoff = (elapsedSec - 600).coerceAtLeast(0)
            val trimmed = (state.transferStats.filter { it.elapsedSec >= cutoff } + point).takeLast(320)
            state.copy(transferStats = trimmed)
        }
    }

    private fun resetTransferStats(startedAt: Long) {
        lastStatSampleSec = 0
        _uiState.update {
            it.copy(
                transferStartedAtMs = startedAt,
                transferElapsedMs = 0L,
                speedBps = 0L,
                readSpeedBps = 0L,
                writeSpeedBps = 0L,
                transferStats = listOf(TransferStatPoint(0, 0L, 0L, 0L, 0L, startedAt))
            )
        }
    }

    private fun finalizeTransferStats(completedAt: Long) {
        if (transferStartedAt <= 0L) return
        val elapsedMs = (completedAt - transferStartedAt).coerceAtLeast(1000L)
        val elapsedSec = (elapsedMs / 1000L).toInt().coerceAtLeast(1)
        _uiState.update { state ->
            val point = TransferStatPoint(
                elapsedSec = elapsedSec,
                speedBytesPerSec = state.speedBps,
                readBytesPerSec = state.readSpeedBps,
                writeBytesPerSec = state.writeSpeedBps,
                transferredBytes = state.transferredBytes,
                timestamp = completedAt
            )
            val cutoff = (elapsedSec - 600).coerceAtLeast(0)
            val existing = state.transferStats.filter { it.elapsedSec >= cutoff && it.elapsedSec < elapsedSec }
            state.copy(
                transferElapsedMs = elapsedMs,
                transferStats = (existing + point).takeLast(320),
                bufferHitRatePct = directPool.hitRatePercent()
            )
        }
    }

    private fun refreshP2pEndpointStatus() {
        val port = p2pNode.listeningPort
        val ip = p2pNode.getLocalIpv4Address() ?: "Wi-Fi待機"
        _uiState.update {
            it.copy(
                p2pActive = port > 0,
                p2pAddress = if (port > 0) "$ip:$port" else ""
            )
        }
    }

    private fun buildSelfBeaconState(): P2pLanNode.SelfBeaconState {
        val s = _uiState.value
        return P2pLanNode.SelfBeaconState(
            role = s.role,
            deviceName = s.deviceName,
            folderName = s.folderName,
            ready = s.scanDone,
            fileCount = s.scannedCount,
            totalBytes = s.scannedTotalBytes,
            busy = s.sessionId != null || s.isBusy
        )
    }

    private fun buildSelfPeerInfo(transport: PeerTransport, host: String?, port: Int?): PeerInfo {
        val s = _uiState.value
        return PeerInfo(
            id = if (transport == PeerTransport.P2P_LAN) "p2p:$deviceId" else deviceId,
            deviceId = deviceId,
            role = s.role,
            deviceName = s.deviceName,
            folderName = s.folderName.takeIf { it.isNotEmpty() },
            storageMode = "saf-native",
            ready = s.scanDone,
            fileCount = s.scannedCount,
            totalBytes = s.scannedTotalBytes,
            busy = s.sessionId != null || s.isBusy,
            transport = transport,
            host = host,
            port = port
        )
    }

    fun checkBatteryOptimizationIgnored(): Boolean {
        val pm = appContext.getSystemService(Context.POWER_SERVICE) as PowerManager
        return pm.isIgnoringBatteryOptimizations(appContext.packageName)
    }

    fun refreshBatteryStatus() {
        val prevStorage = _uiState.value.hasAllFilesAccess
        val nowStorage = StorageSafEngine.hasAllFilesAccess(appContext)
        _uiState.update {
            it.copy(
                batteryOptimizationIgnored = checkBatteryOptimizationIgnored(),
                hasAllFilesAccess = nowStorage,
                startupPermRecord = it.startupPermRecord?.copy(
                    granted = nowStorage || activeTreeUri != null,
                    storagePersisted = nowStorage,
                    lastVerifiedAt = System.currentTimeMillis()
                )
            )
        }
        if (!prevStorage && nowStorage && activeTreeUri != null) {
            appendLog(LogLevel.SUCCESS, "scan", "全ファイルアクセス権限を検出 — POSIX 直接I/Oへ切り替えます")
            rescanActiveFolder()
        }
    }

    fun createBatteryExemptionIntent(): Intent =
        Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).apply {
            data = Uri.parse("package:${appContext.packageName}")
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }

    fun createAllFilesAccessIntent(): Intent {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            Intent(Settings.ACTION_MANAGE_APP_ALL_FILES_ACCESS_PERMISSION).apply {
                data = Uri.parse("package:${appContext.packageName}")
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
        } else {
            Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
                data = Uri.parse("package:${appContext.packageName}")
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
        }
    }

    fun appendLog(level: LogLevel, category: String, message: String, detail: String? = null) {
        val now = System.currentTimeMillis()
        val entry = DiagnosticLogEntry(
            id = UUID.randomUUID().toString(),
            timestamp = now,
            level = level,
            category = category,
            message = message,
            detail = detail
        )
        val persistedSnapshot: List<DiagnosticLogEntry>
        synchronized(logLock) {
            var updated: List<DiagnosticLogEntry> = emptyList()
            _uiState.update { state ->
                updated = compactUiLogs(listOf(entry) + state.logs, 220)
                state.copy(logs = updated)
            }
            persistedSnapshot = updated
        }
        val isErrorOrWarn = level == LogLevel.ERROR || level == LogLevel.WARN
        val shouldRewriteAll = (isErrorOrWarn && now - lastFullLogPersistMs >= 1000L) ||
            (!isErrorOrWarn && now - lastInfoLogPersistMs >= 2000L)
        if (isErrorOrWarn || shouldRewriteAll) {
            if (!isErrorOrWarn) lastInfoLogPersistMs = now
            if (shouldRewriteAll) lastFullLogPersistMs = now
            try {
                logPersistExecutor.execute {
                    if (isErrorOrWarn) {
                        persistence.appendPersistentErrorLine(entry)
                    }
                    if (shouldRewriteAll) {
                        persistence.saveDiagnosticLogs(persistedSnapshot)
                    }
                }
            } catch (_: Throwable) {
            }
        }
    }

    private fun compactUiLogs(list: List<DiagnosticLogEntry>, maxCount: Int): List<DiagnosticLogEntry> {
        if (list.size <= maxCount) return list
        val recentQuota = (maxCount * 2) / 3
        val out = ArrayList<DiagnosticLogEntry>(maxCount)
        val seen = HashSet<String>(maxCount)
        for (i in 0 until recentQuota.coerceAtMost(list.size)) {
            val item = list[i]
            if (seen.add(item.id)) out.add(item)
        }
        for (i in recentQuota until list.size) {
            if (out.size >= maxCount) break
            val item = list[i]
            if ((item.level == LogLevel.ERROR || item.level == LogLevel.WARN) && seen.add(item.id)) {
                out.add(item)
            }
        }
        if (out.size < maxCount) {
            for (i in recentQuota until list.size) {
                if (out.size >= maxCount) break
                val item = list[i]
                if (seen.add(item.id)) out.add(item)
            }
        }
        return out
    }

    fun clearLogs() {
        synchronized(logLock) {
            _uiState.update { it.copy(logs = emptyList()) }
        }
        try {
            logPersistExecutor.execute { persistence.clearDiagnosticLogs() }
        } catch (_: Throwable) {
        }
    }

    fun recordCrashSync(threadName: String, throwable: Throwable) {
        val s = _uiState.value
        val ctx = "role=${s.role.wireValue}, phase=${s.progressPhase}, folder=${s.folderName}, done=${s.completedFiles}/${s.totalFilesToCopy}"
        persistence.writeCrashLogSync(threadName, throwable, ctx)
    }

    fun exportLogsToDownloads(webFormattedText: String, requestedFileName: String): Pair<Uri?, String?> {
        val stamp = SimpleDateFormat("yyyyMMdd-HHmmss", Locale.US).format(Date())
        val cleanName = requestedFileName
            .substringAfterLast('/')
            .substringAfterLast('\\')
            .replace(Regex("[^A-Za-z0-9._-]"), "_")
            .ifEmpty { "syncbridge-logs-$stamp.txt" }
        return try {
            val nativeTail = persistence.readRollingErrorLogTail()
            val combined = buildString {
                if (webFormattedText.isNotBlank()) {
                    append(webFormattedText.trimEnd())
                    append("\n\n")
                }
                append("=== Android Native Persistent Error & Crash Log ===\n")
                if (nativeTail.isNotBlank()) {
                    append(nativeTail.trimEnd())
                    append('\n')
                } else {
                    append("(no native errors or crashes recorded)\n")
                }
            }
            val values = ContentValues().apply {
                put(MediaStore.Downloads.DISPLAY_NAME, cleanName)
                put(MediaStore.Downloads.MIME_TYPE, "text/plain")
                put(MediaStore.Downloads.RELATIVE_PATH, "${Environment.DIRECTORY_DOWNLOADS}/SyncBridge")
            }
            val resolver = appContext.contentResolver
            val outUri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values)
                ?: return null to "ダウンロード領域へのログ保存に失敗しました"
            resolver.openOutputStream(outUri)?.use { out ->
                out.write(combined.toByteArray(Charsets.UTF_8))
                out.flush()
            } ?: return null to "ログ出力ストリームを開けません"
            appendLog(LogLevel.SUCCESS, "sync", "ログファイルを Downloads/SyncBridge へ保存しました: $cleanName")
            outUri to null
        } catch (t: Throwable) {
            appendLog(LogLevel.ERROR, "sync", "ログファイル保存エラー: ${t.message ?: t.javaClass.simpleName}")
            null to (t.message ?: "ログ保存エラー")
        }
    }

    fun clearHistory() {
        persistence.saveHistory(emptyList())
        _uiState.update { it.copy(syncHistory = emptyList()) }
    }

    fun dismissCopyResult() {
        _uiState.update { it.copy(copyResult = null) }
    }

    fun dismissDuplicateDialog(side: String) {
        _uiState.update { state ->
            if (side == "sender") state.copy(senderDuplicateGroups = emptyList())
            else state.copy(receiverDuplicateGroups = emptyList())
        }
    }

    fun dismissStartupDialog() {
        persistence.setStartupPermDismissed(true)
        _uiState.update { it.copy(startupPermDialogNeeded = false) }
    }

    fun markStartupStorageGranted() {
        persistence.setStartupPermDismissed(true)
        _uiState.update {
            it.copy(
                startupPermDialogNeeded = false,
                startupPermRecord = StartupStoragePermissionRecord(
                    granted = true,
                    persistent = true,
                    storagePersisted = StorageSafEngine.hasAllFilesAccess(appContext),
                    method = "fsa",
                    folderName = it.folderName.takeIf { f -> f.isNotEmpty() },
                    role = it.role
                )
            )
        }
    }

    fun updateOptions(next: SyncOptions) {
        persistence.saveSyncOptions(next)
        _uiState.update { it.copy(options = next) }
    }

    fun updateOptionsFromJson(optionsJson: String) {
        try {
            val obj = JSONObject(optionsJson)
            val prev = _uiState.value.options
            val next = SyncOptions(
                deleteRemoved = obj.optBoolean("deleteRemoved", prev.deleteRemoved),
                verifyHashOnMtimeMismatch = obj.optBoolean("verifyHashOnMtimeMismatch", prev.verifyHashOnMtimeMismatch),
                skipHiddenFiles = obj.optBoolean("skipHiddenFiles", prev.skipHiddenFiles),
                stagingMode = if (obj.has("stagingMode")) StagingMode.fromWire(obj.optString("stagingMode")) else prev.stagingMode,
                preserveTimestamp = obj.optBoolean("preserveTimestamp", prev.preserveTimestamp),
                preferMediaCaptureTimestamp = obj.optBoolean("preferMediaCaptureTimestamp", prev.preferMediaCaptureTimestamp)
            )
            updateOptions(next)
        } catch (_: Throwable) {
        }
    }

    fun setDeviceName(name: String) {
        val cleanName = name.trim().ifEmpty { "Android-Native" }.take(40)
        persistence.saveDeviceName(cleanName)
        _uiState.update { it.copy(deviceName = cleanName, pairError = null) }
        sendPeerUpdate()
    }

    fun setRole(roleWire: String) {
        val nextRole = DeviceRole.fromWire(roleWire)
        if (_uiState.value.role == nextRole) {
            sendPeerUpdate(forcePartnerFlip = true)
            return
        }
        persistence.saveRole(nextRole)
        _uiState.update {
            it.copy(
                role = nextRole,
                diffSummary = null,
                senderDuplicateGroups = emptyList(),
                receiverDuplicateGroups = emptyList()
            )
        }
        sendPeerUpdate(forcePartnerFlip = true)
        if (activeTreeUri == null) {
            restoreRoleProfileIfPermitted(nextRole)
        } else {
            sendLocalTree()
        }
    }

    fun swapRoles() {
        val nextRole = _uiState.value.role.toggled()
        persistence.saveRole(nextRole)
        _uiState.update {
            it.copy(
                role = nextRole,
                diffSummary = null,
                senderDuplicateGroups = emptyList(),
                receiverDuplicateGroups = emptyList()
            )
        }
        sendPeerUpdate(forcePartnerFlip = true)
        appendLog(LogLevel.INFO, "sync", "役割を ${nextRole.wireValue} へ切り替えました")
        if (activeTreeUri == null) {
            restoreRoleProfileIfPermitted(nextRole)
        } else {
            sendLocalTree()
        }
    }

    private fun restoreRoleProfileIfPermitted(targetRole: DeviceRole) {
        val persistedSet = getPersistedTreeUriSet(targetRole, refresh = true)
        val lastId = persistence.getLastProfileId(targetRole)
        val roleProfiles = _uiState.value.savedProfiles.filter { it.role == targetRole }
        val preferred = roleProfiles.find { it.id == lastId } ?: roleProfiles.firstOrNull()
        if (preferred != null && persistedSet.contains(preferred.treeUriString)) {
            selectFolderUri(Uri.parse(preferred.treeUriString), existingProfileId = preferred.id)
        } else {
            _uiState.update { it.copy(pendingRestoreProfile = preferred) }
        }
    }

    private fun toWsBase(httpUrl: String): String {
        val trimmed = httpUrl.trim().trimEnd('/')
        return when {
            trimmed.startsWith("https://") -> "wss://" + trimmed.removePrefix("https://")
            trimmed.startsWith("http://") -> "ws://" + trimmed.removePrefix("http://")
            else -> trimmed
        }
    }

    fun setRelayEnabled(enabled: Boolean) {
        persistence.setRelayEnabled(enabled)
        _uiState.update { it.copy(relayEnabled = enabled) }
        if (enabled) {
            connect(silentIfOffline = false)
        } else {
            relayConnecting.set(false)
            controlWs?.close(1000, "relay disabled")
            controlWs = null
            relayPeersCache = emptyList()
            _uiState.update { it.copy(wsConnected = false) }
            rebuildDiscoveredPeers()
            appendLog(LogLevel.INFO, "p2p", "純粋P2Pモード（中継サーバー無効）に切り替えました")
        }
    }

    private fun isValidWsHostPort(host: String?, port: Int?): Boolean {
        if (host.isNullOrBlank() || port == null || port !in 1..65535) return false
        val trimmed = host.trim()
        if (trimmed.contains(':') || trimmed.contains('/') || trimmed.contains(' ')) return false
        return trimmed != "0.0.0.0" && trimmed != "127.0.0.1"
    }

    fun connect(silentIfOffline: Boolean = false) {
        if (!_uiState.value.relayEnabled) return
        val server = _uiState.value.serverUrl.trim()
        if (server.isEmpty()) return
        if (!relayConnecting.compareAndSet(false, true)) return

        controlWs?.close(1000, "reconnect")
        val wsUrl = "${toWsBase(server)}/ws"
        if (!(wsUrl.startsWith("ws://") || wsUrl.startsWith("wss://"))) {
            relayConnecting.set(false)
            if (!silentIfOffline) {
                appendLog(LogLevel.WARN, "ws", "中継サーバーURLが無効です: $wsUrl")
            }
            return
        }
        if (!silentIfOffline) {
            appendLog(LogLevel.INFO, "ws", "中継サーバーへ接続中: $wsUrl")
        }
        try {
            val req = Request.Builder().url(wsUrl).build()
            controlWs = httpClient.newWebSocket(req, object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    relayConnecting.set(false)
                    _uiState.update { it.copy(wsConnected = true, pairError = null) }
                    appendLog(LogLevel.SUCCESS, "ws", "中継チャネル (/ws) に接続しました")
                    sendAnnounce()
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    handleControlJson(text, fromP2p = false, p2pConnId = null)
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    relayConnecting.set(false)
                    _uiState.update { it.copy(wsConnected = false) }
                    webSocket.close(1000, null)
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    relayConnecting.set(false)
                    _uiState.update { it.copy(wsConnected = false) }
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    relayConnecting.set(false)
                    _uiState.update { it.copy(wsConnected = false) }
                    val now = System.currentTimeMillis()
                    if (!silentIfOffline || now - lastRelayErrorLogAt > 60_000L) {
                        lastRelayErrorLogAt = now
                        appendLog(
                            LogLevel.WARN,
                            "ws",
                            "中継サーバー未接続 (同一Wi-FiのP2P LAN検出は継続稼働中): ${t.message ?: "offline"}"
                        )
                    }
                }
            })
        } catch (t: Throwable) {
            relayConnecting.set(false)
            _uiState.update { it.copy(wsConnected = false) }
            if (!silentIfOffline) {
                appendLog(LogLevel.WARN, "ws", "中継サーバー接続初期化エラー: ${t.message ?: t.javaClass.simpleName}")
            }
        }
    }

    fun refreshDiscovery() {
        p2pNode.refreshDiscovery()
        if (_uiState.value.relayEnabled) {
            if (_uiState.value.wsConnected) {
                controlWs?.send(JSONObject().put("type", "discovery:refresh").toString())
            } else {
                connect(silentIfOffline = false)
            }
            appendLog(LogLevel.INFO, "p2p", "P2P (LAN/Wi-Fi) と中継サーバーの端末再検索を実行しました")
        } else {
            appendLog(LogLevel.INFO, "p2p", "P2P (LAN/Wi-Fi) 端末の再検索を実行しました")
        }
    }

    fun restoreProfile(profile: SavedFolderProfile) {
        try {
            val uri = Uri.parse(profile.treeUriString)
            selectFolderUri(uri, existingProfileId = profile.id)
        } catch (t: Throwable) {
            _uiState.update { it.copy(folderError = "保存済みフォルダを開けません: ${t.message}") }
            appendLog(LogLevel.ERROR, "scan", "保存済みフォルダを開けません: ${t.message}")
        }
    }

    fun restoreProfileById(profileId: String) {
        val profile = _uiState.value.savedProfiles.find { it.id == profileId }
        if (profile != null) {
            restoreProfile(profile)
        }
    }

    fun deleteProfile(id: String) {
        val updated = _uiState.value.savedProfiles.filterNot { it.id == id }
        persistence.saveProfiles(updated)
        _uiState.update {
            it.copy(
                savedProfiles = updated,
                pendingRestoreProfile = if (it.pendingRestoreProfile?.id == id) null else it.pendingRestoreProfile,
                activeProfileId = if (it.activeProfileId == id) null else it.activeProfileId
            )
        }
        sendAvailableFolders()
    }

    fun removeCoupledDevice(selfName: String, partnerName: String) {
        val updated = _uiState.value.coupledDevices.filterNot {
            it.selfDeviceName == selfName && it.partnerDeviceName == partnerName
        }
        persistence.saveCoupledDevices(updated)
        _uiState.update { it.copy(coupledDevices = updated) }
        appendLog(LogLevel.INFO, "pair", "カップリング解除: $selfName ↔ $partnerName")
    }

    fun rescanActiveFolder() {
        val cur = _uiState.value
        if (cur.isBusy) {
            appendLog(LogLevel.WARN, "scan", "転送中のため再走査を実行できません")
            return
        }
        if (cur.isScanning) return
        val uri = activeTreeUri ?: cur.activeProfileId?.let { pid ->
            cur.savedProfiles.find { it.id == pid }?.treeUriString?.let {
                try { Uri.parse(it) } catch (_: Throwable) { null }
            }
        }
        if (uri == null) {
            _uiState.update { it.copy(folderError = "再走査対象のフォルダが見つかりません") }
            appendLog(LogLevel.WARN, "scan", "再走査対象のフォルダ URI が未設定です")
            return
        }
        selectFolderUri(uri, existingProfileId = cur.activeProfileId)
    }

    fun refreshDualTrees() {
        sendLocalTree()
        sendControlJson(JSONObject().put("type", "sync:request-tree"))
    }

    fun selectFolderUri(treeUri: Uri, existingProfileId: String? = null) {
        if (_uiState.value.isBusy) {
            appendLog(LogLevel.WARN, "scan", "転送中はフォルダを切り替え・再走査できません")
            return
        }
        val myGen = scanGeneration.incrementAndGet()
        duplicateScanJob?.cancel()
        duplicateScanJob = null
        manualDedupeJob?.cancel()
        manualDedupeJob = null
        synchronized(localDedupeLock) {
            lastLocalDedupeClusters = emptyList()
        }
        val isSameFolderRescan = (activeTreeUri == treeUri)
        if (!isSameFolderRescan) {
            localEmptyDirSet.clear()
        }
        activeTreeUri = treeUri
        persistence.setStartupPermDismissed(true)

        _uiState.update {
            val preservedName = if (isSameFolderRescan && it.folderName.isNotEmpty() && it.folderName != "走査準備中...") {
                it.folderName
            } else {
                "走査準備中..."
            }
            it.copy(
                folderName = preservedName,
                isScanning = true,
                scanDone = false,
                scannedCount = 0,
                scannedTotalBytes = 0L,
                folderError = null,
                startupPermDialogNeeded = false,
                progressPhase = "scanning",
                phase = "フォルダへアクセス中...",
                diffSummary = null,
                senderDuplicateGroups = emptyList(),
                receiverDuplicateGroups = emptyList(),
                localDedupeScanning = false,
                localDedupeDeleting = false,
                localDedupeProgress = "",
                localDedupeClustersJson = "[]",
                localEmptyDirs = if (isSameFolderRescan) localEmptyDirSet.sorted() else emptyList()
            )
        }

        scanExecutor.execute {
            if (scanGeneration.get() != myGen) return@execute
            try {
                refreshPersistedUriCache()
                val hasAllFiles = StorageSafEngine.hasAllFilesAccess(appContext)
                var engine: StorageSafEngine? = null

                synchronized(pipelineLock) {
                    if (scanGeneration.get() != myGen) return@execute
                    val existing = safEngine
                    if (existing != null && existing.matchesTreeAndMode(treeUri, hasAllFiles) && rxPipeline != null && txPipeline != null) {
                        existing.clearCaches()
                        engine = existing
                    } else {
                        try {
                            rxPipeline?.shutdown()
                        } catch (_: Throwable) {
                        }
                        try {
                            txPipeline?.shutdown()
                        } catch (_: Throwable) {
                        }
                        rxPipeline = null
                        txPipeline = null

                        val created = StorageSafEngine(appContext, treeUri)
                        if (scanGeneration.get() != myGen) return@execute
                        safEngine = created
                        engine = created
                        val pipelineRootKey = treeUri.toString()

                        rxPipeline = ReceiverWritePipeline(
                        safEngine = created,
                        bufferPool = directPool,
                        stagingManager = stagingManager,
                        preserveTimestampProvider = { _uiState.value.options.preserveTimestamp },
                        preferCaptureTimestampProvider = { _uiState.value.options.preferMediaCaptureTimestamp },
                        onFlowControl = { used, cap, paused ->
                            sendControlJson(JSONObject().apply {
                                put("type", "sync:flow-control")
                                put("transferId", currentTransferId)
                                put("usedBytes", used)
                                put("capacityBytes", cap)
                                put("paused", paused)
                                put("writeBytesPerSec", _uiState.value.writeSpeedBps)
                            })
                            _uiState.update {
                                it.copy(
                                    bufferUsedBytes = used,
                                    bufferCapacityBytes = cap,
                                    writePaused = paused,
                                    bufferHitRatePct = directPool.hitRatePercent()
                                )
                            }
                        },
                        onFilesWrittenBatch = { writtenBatch ->
                            val ackArr = JSONArray()
                            val cacheEntries = ArrayList<HashCacheEntryInput>(writtenBatch.size)
                            val isStaging = stagingManager.isStagingActive()
                            var deltaBytes = 0L
                            for (item in writtenBatch) {
                                // In direct SD mode, defer storing the final SHA-256 hash until the
                                // single sequential post-copy batch verification pass finishes.
                                val storedHash = if (isStaging) item.sourceHash else null
                                val meta = FileEntryMeta(item.relativePath, item.destSize, item.destLastModified, storedHash)
                                val prev = localFilesByPath.put(item.relativePath, meta)
                                deltaBytes += item.destSize - (prev?.size ?: 0L)
                                receiverWrittenPaths.add(item.relativePath)
                                if (isStaging && !item.sourceHash.isNullOrEmpty()) {
                                    cacheEntries.add(
                                        HashCacheEntryInput(
                                            relativePath = item.relativePath,
                                            size = item.destSize,
                                            lastModified = item.destLastModified,
                                            sha256 = item.sourceHash
                                        )
                                    )
                                }
                                pendingWritten[item.relativePath] = ManifestEntry(
                                    relativePath = item.relativePath,
                                    sourceSize = item.destSize,
                                    sourceLastModified = item.destLastModified,
                                    sourceHash = storedHash,
                                    destSize = item.destSize,
                                    destLastModifiedAtBackup = item.destLastModified,
                                    backedUpAt = System.currentTimeMillis()
                                )
                                ackArr.put(JSONObject().apply {
                                    put("relativePath", item.relativePath)
                                    put("status", "written")
                                })
                            }
                            val updatedTotalBytes = if (deltaBytes != 0L) {
                                localTotalBytes.addAndGet(deltaBytes)
                            } else {
                                localTotalBytes.get()
                            }
                            if (cacheEntries.isNotEmpty()) {
                                val folderLabel = _uiState.value.folderName.takeIf { it.isNotEmpty() && it != "走査準備中..." }
                                    ?: created.getRootFolderName()
                                persistHashCacheEntriesAsync(DeviceRole.RECEIVER, pipelineRootKey, folderLabel, cacheEntries)
                            }
                            if (!isStaging) {
                                rxPipeline?.forgetVerifiedHashes(writtenBatch.map { it.relativePath })
                            }
                            val tid = writtenBatch.firstOrNull()?.transferId ?: currentTransferId
                            if (writtenBatch.size == 1) {
                                val one = writtenBatch[0]
                                sendControlJson(JSONObject().apply {
                                    put("type", "file:ack")
                                    put("transferId", tid)
                                    put("relativePath", one.relativePath)
                                    put("status", "written")
                                })
                            } else {
                                sendControlJson(JSONObject().apply {
                                    put("type", "file:ack-batch")
                                    put("transferId", tid)
                                    put("acks", ackArr)
                                    put("items", ackArr)
                                })
                            }

                            _uiState.update { state ->
                                state.copy(
                                    completedFiles = receiverWrittenPaths.size,
                                    scannedCount = localFilesByPath.size,
                                    scannedTotalBytes = updatedTotalBytes.coerceAtLeast(0L)
                                )
                            }
                        },
                        onHashMismatch = { tid, relPath, expectedHash, actualHash ->
                            receiverWrittenPaths.remove(relPath)
                            val removedMeta = localFilesByPath.remove(relPath)
                            val updatedTotalBytes = if (removedMeta != null) {
                                localTotalBytes.addAndGet(-removedMeta.size)
                            } else {
                                localTotalBytes.get()
                            }
                            pendingWritten.remove(relPath)
                            destManifest.remove(relPath)
                            deleteHashCacheEntriesAsync(DeviceRole.RECEIVER, pipelineRootKey, listOf(relPath))
                            val retryCnt = receiverHashMismatchRetryCount.incrementAndGet()
                            _uiState.update { state ->
                                state.copy(
                                    completedFiles = receiverWrittenPaths.size,
                                    hashMismatchRetryCount = retryCnt,
                                    scannedCount = localFilesByPath.size,
                                    scannedTotalBytes = updatedTotalBytes.coerceAtLeast(0L)
                                )
                            }
                            appendLog(
                                LogLevel.WARN,
                                "sync",
                                "書込後SHA-256不一致のため書込ファイルを削除し再送信要求: $relPath"
                            )
                            sendControlJson(JSONObject().apply {
                                put("type", "file:ack")
                                put("transferId", tid)
                                put("relativePath", relPath)
                                put("status", "hash_mismatch")
                                put("expectedHash", expectedHash)
                                put("actualHash", actualHash)
                            })
                        },
                        onProgressBytes = { _, bps, totalWritten, activePath ->
                            if (!writeStartLogged && totalWritten > 0L) {
                                writeStartLogged = true
                                appendLog(
                                    LogLevel.INFO,
                                    "worker",
                                    "受信先書き込み開始 (${created.ioMode.labelJa} + DirectBuffer): $activePath"
                                )
                            }
                            val activeList = if (activePath.isNotEmpty()) listOf(activePath) else emptyList()
                            _uiState.update {
                                it.copy(
                                    transferredBytes = totalWritten,
                                    writeSpeedBps = bps,
                                    speedBps = bps,
                                    activeFilePath = activePath,
                                    localActivePaths = activeList
                                )
                            }
                        },
                        onError = { path, err ->
                            appendLog(
                                LogLevel.ERROR,
                                "worker",
                                if (path.isNotEmpty()) "書込エラー ($path): $err" else "書込警告: $err"
                            )
                            if (path.isNotEmpty() && path != "frame-decode" && _uiState.value.role == DeviceRole.RECEIVER) {
                                sendControlJson(JSONObject().apply {
                                    put("type", "file:ack")
                                    put("relativePath", path)
                                    put("status", "error")
                                    put("reason", err)
                                })
                            }
                        }
                    )

                    txPipeline = SenderReadPipeline(
                        safEngine = created,
                        bufferPool = directPool,
                        laneManager = laneManager,
                        onProgress = { delta, netSendBps, readBps, readQ, currentFile ->
                            if (!readStartLogged && delta > 0L) {
                                readStartLogged = true
                                appendLog(
                                    LogLevel.INFO,
                                    "worker",
                                    "並列読込 (${created.ioMode.labelJa}) & 2レーン共有転送開始: $currentFile"
                                )
                            }
                            val activeList = if (currentFile.isNotEmpty()) listOf(currentFile) else emptyList()
                            _uiState.update {
                                it.copy(
                                    transferredBytes = it.transferredBytes + delta,
                                    speedBps = netSendBps,
                                    readSpeedBps = readBps,
                                    readQueueBytes = readQ,
                                    activeFilePath = currentFile,
                                    localActivePaths = activeList,
                                    progressPhase = "transferring",
                                    phase = "転送中: $currentFile",
                                    bufferHitRatePct = directPool.hitRatePercent()
                                )
                            }
                            emitSenderTelemetry(force = false)
                        },
                        onHashComputed = { relPath, sha ->
                            computedSourceHashes[relPath] = sha
                            val existingMeta = localFilesByPath[relPath]
                            if (existingMeta != null) {
                                if (existingMeta.hash != sha) {
                                    localFilesByPath[relPath] = existingMeta.copy(hash = sha)
                                }
                                if (sha.isNotEmpty()) {
                                    val folderLabel = _uiState.value.folderName.takeIf { it.isNotEmpty() && it != "走査準備中..." }
                                        ?: created.getRootFolderName()
                                    persistHashCacheEntriesAsync(
                                        DeviceRole.SENDER,
                                        pipelineRootKey,
                                        folderLabel,
                                        listOf(
                                            HashCacheEntryInput(
                                                relativePath = relPath,
                                                size = existingMeta.size,
                                                lastModified = existingMeta.lastModified,
                                                sha256 = sha
                                            )
                                        )
                                    )
                                }
                            }
                        },
                        onError = { path, err ->
                            val isWaitWarn = path.isEmpty() && err.contains("送信待機中")
                            appendLog(
                                if (isWaitWarn) LogLevel.WARN else LogLevel.ERROR,
                                "worker",
                                if (path.isNotEmpty()) "読込エラー ($path): $err" else if (isWaitWarn) err else "転送エラー: $err"
                            )
                            if (path.isNotEmpty() && !err.startsWith("SHA計算タイムアウト")) {
                                txMismatchFailedPaths.add(path)
                                ackedPaths.remove(path)
                                _uiState.update {
                                    it.copy(
                                        completedFiles = ackedPaths.size,
                                        failedFiles = txMismatchFailedPaths.size
                                    )
                                }
                            }
                        },
                        onFileForceFailed = { relPath ->
                            txMismatchFailedPaths.add(relPath)
                            ackedPaths.remove(relPath)
                            _uiState.update {
                                it.copy(
                                    completedFiles = ackedPaths.size,
                                    failedFiles = txMismatchFailedPaths.size
                                )
                            }
                            appendLog(LogLevel.ERROR, "sync", "再送信上限に達したため失敗確定: $relPath")
                        },
                        onAllEnqueued = {
                            appendLog(LogLevel.INFO, "sync", "全ファイル送信・受信ACK確認完了 — 最終検証を実行します")
                            scope.launch { finalizeSenderTransferAfterVerify() }
                        }
                    )
                    }
                }

                val activeEngine = engine ?: return@execute
                if (scanGeneration.get() != myGen) return@execute

                val t0 = System.currentTimeMillis()
                val folderName = activeEngine.getRootFolderName()
                _uiState.update {
                    it.copy(
                        folderName = folderName,
                        ioMode = activeEngine.ioMode,
                        phase = "高速走査中 (${activeEngine.ioMode.labelJa})..."
                    )
                }
                emitPhaseUpdate("scanning", "ローカルフォルダをスキャン中...")
                appendLog(LogLevel.INFO, "scan", "スキャン開始 [${activeEngine.ioMode.labelJa}]: $folderName")

                val manifest = activeEngine.readManifest()
                if (scanGeneration.get() != myGen) return@execute
                destManifest.clear()
                destManifest.putAll(manifest)

                val lastScanUiUpdateAt = AtomicLong(0L)
                val files = activeEngine.scanAllFiles(
                    skipHidden = _uiState.value.options.skipHiddenFiles,
                    isCancelled = { scanGeneration.get() != myGen }
                ) { count, total ->
                    if (scanGeneration.get() != myGen) return@scanAllFiles
                    val now = System.currentTimeMillis()
                    val prev = lastScanUiUpdateAt.get()
                    if (now - prev >= 120L && lastScanUiUpdateAt.compareAndSet(prev, now)) {
                        _uiState.update { it.copy(scannedCount = count, scannedTotalBytes = total) }
                    }
                }
                if (scanGeneration.get() != myGen) return@execute

                val currentRole = _uiState.value.role
                val rootKey = treeUri.toString()
                flushPendingHashCacheSync()
                val reconcile = try {
                    hashCacheDb.reconcileScannedFiles(
                        role = currentRole,
                        rootFolder = rootKey,
                        rootFolderName = folderName,
                        scannedFiles = files,
                        skipHiddenFiles = _uiState.value.options.skipHiddenFiles
                    )
                } catch (_: Throwable) {
                    ReconcileScanResult(files = files, hitCount = 0, prunedCount = 0)
                }
                val hydratedFiles = reconcile.files

                localFiles = hydratedFiles
                localFilesByPath.clear()
                for (f in hydratedFiles) localFilesByPath[f.relativePath] = f
                val totalBytes = hydratedFiles.sumOf { it.size }
                localTotalBytes.set(totalBytes)
                val folders = DiffAndTreeEngine.buildFolderSummaries(hydratedFiles)
                val scanMs = (System.currentTimeMillis() - t0).coerceAtLeast(1L)

                val savedId = saveOrUpdateProfile(
                    role = currentRole,
                    folderName = folderName,
                    treeUriString = rootKey,
                    fileCount = hydratedFiles.size,
                    totalBytes = totalBytes,
                    preferredId = existingProfileId
                )
                persistence.saveLastProfileId(currentRole, savedId)
                val nextVer = localVersionGen.incrementAndGet()

                if (scanGeneration.get() != myGen) return@execute

                _uiState.update {
                    it.copy(
                        isScanning = false,
                        scanDone = true,
                        ioMode = activeEngine.ioMode,
                        activeProfileId = savedId,
                        pendingRestoreProfile = null,
                        scannedCount = hydratedFiles.size,
                        scannedTotalBytes = totalBytes,
                        localFilesVersion = nextVer,
                        localFolders = folders,
                        progressPhase = "idle",
                        phase = "走査完了 (${hydratedFiles.size}件 · ${scanMs}ms)",
                        startupPermRecord = StartupStoragePermissionRecord(
                            granted = true,
                            persistent = true,
                            storagePersisted = StorageSafEngine.hasAllFilesAccess(appContext),
                            method = "fsa",
                            folderName = folderName,
                            role = it.role,
                            grantedAt = System.currentTimeMillis(),
                            lastVerifiedAt = System.currentTimeMillis()
                        )
                    )
                }
                val cacheNote = if (reconcile.hitCount > 0 || reconcile.prunedCount > 0) {
                    " / DBキャッシュ一致:${reconcile.hitCount}件 不在削除:${reconcile.prunedCount}件"
                } else {
                    ""
                }
                appendLog(
                    LogLevel.SUCCESS,
                    "scan",
                    "スキャン完了 [${activeEngine.ioMode.labelJa}]: $folderName (${hydratedFiles.size}件 / ${scanMs}ms$cacheNote)"
                )
                emitPhaseUpdate("idle", "スキャン完了 (${hydratedFiles.size}件)")
                sendPeerUpdate()
                sendControlJson(JSONObject().apply {
                    put("type", "sync:scan-complete")
                    put("role", _uiState.value.role.wireValue)
                    put("folderName", folderName)
                    put("fileCount", hydratedFiles.size)
                    put("totalBytes", totalBytes)
                })
                sendLocalTree()
                val isExtSd = activeEngine.isExternalRemovableStorage()
                val sp = stagingManager.getSpaceSnapshot(forceRefresh = true)
                _uiState.update {
                    it.copy(
                        isExternalSdDest = isExtSd,
                        internalFreeBytes = sp.freeInternalBytes,
                        stagingQuotaBytes = sp.effectiveQuotaBytes
                    )
                }
                if (currentRole == DeviceRole.RECEIVER) {
                    stagingManager.resumeIfPending(activeEngine, rootKey)
                }
                duplicateScanJob = scope.launch { scanDuplicateCandidatesAsync(activeEngine, hydratedFiles, myGen) }
                maybeTriggerAutoTransfer()
            } catch (t: Throwable) {
                if (scanGeneration.get() == myGen) {
                    _uiState.update {
                        it.copy(
                            isScanning = false,
                            folderName = if (it.folderName == "走査準備中...") "" else it.folderName,
                            folderError = t.message ?: "フォルダアクセスまたは走査に失敗しました",
                            progressPhase = "error",
                            phase = "スキャン失敗"
                        )
                    }
                    appendLog(LogLevel.ERROR, "scan", "スキャンエラー: ${t.message ?: t.javaClass.simpleName}")
                }
            }
        }
    }

    private fun scanDuplicateCandidatesAsync(engine: StorageSafEngine, files: List<FileEntryMeta>, myGen: Int) {
        try {
            if (scanGeneration.get() != myGen) return
            if (files.size < 2 || files.size > 15000) return
            val bySize = files.filter { it.size > 0L }.groupBy { it.size }.filterValues { it.size >= 2 }
            if (bySize.isEmpty()) return

            val candidateFiles = bySize.values.flatten()
            if (candidateFiles.size > 600) return // Guard huge homogeneous pools

            val hashedBySha = HashMap<String, MutableList<FileEntryMeta>>()
            val newlyHashedEntries = ArrayList<HashCacheEntryInput>()
            val currentRole = _uiState.value.role
            for (f in candidateFiles) {
                if (scanGeneration.get() != myGen) return
                try {
                    val existingHash = f.hash
                    val sha = if (!existingHash.isNullOrEmpty()) {
                        existingHash
                    } else {
                        val (_, computed) = engine.computeSha256Direct(f.relativePath, directPool, f.size) {
                            scanGeneration.get() != myGen
                        }
                        if (scanGeneration.get() == myGen && computed.isNotEmpty()) {
                            localFilesByPath[f.relativePath]?.let { cur ->
                                localFilesByPath[f.relativePath] = cur.copy(hash = computed)
                            }
                            newlyHashedEntries.add(
                                HashCacheEntryInput(
                                    relativePath = f.relativePath,
                                    size = f.size,
                                    lastModified = f.lastModified,
                                    sha256 = computed
                                )
                            )
                        }
                        computed
                    }
                    if (sha.isNotEmpty()) {
                        hashedBySha.getOrPut(sha) { ArrayList(2) }.add(f.copy(hash = sha))
                    }
                } catch (_: Throwable) {
                }
            }
            if (scanGeneration.get() != myGen) return
            if (newlyHashedEntries.isNotEmpty()) {
                localFiles = localFilesByPath.values.sortedBy { it.relativePath }
                persistHashCacheEntriesAsync(
                    role = currentRole,
                    rootFolder = activeTreeUri?.toString(),
                    rootFolderName = _uiState.value.folderName,
                    entries = newlyHashedEntries
                )
            }
            if (currentRole == DeviceRole.SENDER) {
                val groups = ArrayList<SenderDuplicateGroup>()
                for ((sha, list) in hashedBySha) {
                    if (list.size < 2) continue
                    val sorted = list.sortedWith(compareBy<FileEntryMeta> { it.lastModified }.thenBy { it.relativePath })
                    val keep = sorted.first()
                    val keepEntry = toDuplicateFileEntry(keep)
                    val candidates = sorted.drop(1).map { item ->
                        SenderDuplicateCandidate(
                            entry = toDuplicateFileEntry(item),
                            isNewer = item.lastModified > keep.lastModified,
                            copySkipped = false
                        )
                    }
                    groups.add(
                        SenderDuplicateGroup(
                            groupId = "src-${sha.take(12)}-${keep.size}",
                            hash = sha,
                            size = keep.size,
                            keepFile = keepEntry,
                            candidates = candidates
                        )
                    )
                }
                if (groups.isNotEmpty() && scanGeneration.get() == myGen) {
                    _uiState.update { it.copy(senderDuplicateGroups = groups) }
                    appendLog(LogLevel.INFO, "scan", "送信元で重複ファイルグループを ${groups.size}件 検出しました")
                }
            } else {
                val groups = ArrayList<ReceiverDuplicateGroup>()
                for ((sha, list) in hashedBySha) {
                    if (list.size < 2) continue
                    val sorted = list.sortedWith(compareBy<FileEntryMeta> { it.lastModified }.thenBy { it.relativePath })
                    val oldest = sorted.first().lastModified
                    val hasNewer = sorted.any { it.lastModified > oldest }
                    val kind = if (hasNewer) "newer_available" else "same_date_diff_folders"
                    val entries = sorted.mapIndexed { idx, item ->
                        ReceiverDuplicateEntry(
                            entry = toDuplicateFileEntry(item),
                            isOldest = idx == 0
                        )
                    }
                    groups.add(
                        ReceiverDuplicateGroup(
                            groupId = "dst-${sha.take(12)}-${sorted.first().size}",
                            hash = sha,
                            size = sorted.first().size,
                            kind = kind,
                            oldestLastModified = oldest,
                            entries = entries
                        )
                    )
                }
                if (groups.isNotEmpty() && scanGeneration.get() == myGen) {
                    _uiState.update { it.copy(receiverDuplicateGroups = groups) }
                    appendLog(LogLevel.INFO, "scan", "受信先で重複ファイルグループを ${groups.size}件 検出しました")
                }
            }
        } catch (_: Throwable) {
        }
    }

    private fun toDuplicateFileEntry(meta: FileEntryMeta): DuplicateFileEntry {
        val slash = meta.relativePath.lastIndexOf('/')
        val folderPath = if (slash > 0) meta.relativePath.substring(0, slash) else ""
        val fileName = if (slash >= 0) meta.relativePath.substring(slash + 1) else meta.relativePath
        return DuplicateFileEntry(
            relativePath = meta.relativePath,
            folderPath = folderPath,
            fileName = fileName,
            size = meta.size,
            lastModified = meta.lastModified
        )
    }

    fun deleteSourceFilesJson(pathsJson: String): String {
        val engine = safEngine ?: return "{\"deletedPaths\":[]}"
        val arr = try { JSONArray(pathsJson) } catch (_: Throwable) { return "{\"deletedPaths\":[]}" }
        val deleted = ArrayList<String>()
        for (i in 0 until arr.length()) {
            val rel = arr.optString(i)
            if (rel.isNotEmpty() && engine.deleteRelativeFile(rel)) {
                localFilesByPath.remove(rel)
                deleted.add(rel)
            }
        }
        if (deleted.isNotEmpty()) {
            deleteHashCacheEntriesAsync(DeviceRole.SENDER, activeTreeUri?.toString(), deleted)
            val nextList = localFilesByPath.values.sortedBy { it.relativePath }
            localFiles = nextList
            val nextTotal = nextList.sumOf { it.size }
            localTotalBytes.set(nextTotal)
            val ver = localVersionGen.incrementAndGet()
            val delSet = deleted.toHashSet()
            _uiState.update { state ->
                val nextGroups = state.senderDuplicateGroups.mapNotNull { g ->
                    if (delSet.contains(g.keepFile.relativePath)) null
                    else {
                        val rem = g.candidates.filterNot { delSet.contains(it.entry.relativePath) }
                        if (rem.isEmpty()) null else g.copy(candidates = rem)
                    }
                }
                state.copy(
                    scannedCount = nextList.size,
                    scannedTotalBytes = nextTotal,
                    localFilesVersion = ver,
                    localFolders = DiffAndTreeEngine.buildFolderSummaries(nextList),
                    senderDuplicateGroups = nextGroups
                )
            }
            sendLocalTree()
            sendPeerUpdate()
        }
        return JSONObject().put("deletedPaths", JSONArray(deleted)).toString()
    }

    fun deleteDestFilesJson(pathsJson: String): String {
        val engine = safEngine ?: return "{\"deletedPaths\":[]}"
        val arr = try { JSONArray(pathsJson) } catch (_: Throwable) { return "{\"deletedPaths\":[]}" }
        val deleted = ArrayList<String>()
        for (i in 0 until arr.length()) {
            val rel = arr.optString(i)
            if (rel.isNotEmpty() && engine.deleteRelativeFile(rel)) {
                localFilesByPath.remove(rel)
                destManifest.remove(rel)
                deleted.add(rel)
            }
        }
        if (deleted.isNotEmpty()) {
            deleteHashCacheEntriesAsync(DeviceRole.RECEIVER, activeTreeUri?.toString(), deleted)
            val nextList = localFilesByPath.values.sortedBy { it.relativePath }
            localFiles = nextList
            val nextTotal = nextList.sumOf { it.size }
            localTotalBytes.set(nextTotal)
            val ver = localVersionGen.incrementAndGet()
            val delSet = deleted.toHashSet()
            scope.launch {
                try { engine.writeManifest(destManifest) } catch (_: Throwable) {}
            }
            _uiState.update { state ->
                val nextGroups = state.receiverDuplicateGroups.mapNotNull { g ->
                    val rem = g.entries.filterNot { delSet.contains(it.entry.relativePath) }
                    if (rem.size < 2) null else g.copy(entries = rem)
                }
                state.copy(
                    scannedCount = nextList.size,
                    scannedTotalBytes = nextTotal,
                    localFilesVersion = ver,
                    localFolders = DiffAndTreeEngine.buildFolderSummaries(nextList),
                    receiverDuplicateGroups = nextGroups
                )
            }
            sendLocalTree()
            sendPeerUpdate()
        }
        return JSONObject().put("deletedPaths", JSONArray(deleted)).toString()
    }

    /**
     * Full native local duplicate scanner + optional automatic deletion.
     * Works for both sender and receiver folders using StorageSafEngine + SyncHashCacheDb.
     */
    fun startLocalDuplicateScanJson(policyJson: String, autoDelete: Boolean) {
        val engine = safEngine
        val cur = _uiState.value
        if (engine == null || cur.folderName.isEmpty()) {
            appendLog(LogLevel.WARN, "scan", "フォルダが未選択のため重複検出を実行できません")
            return
        }
        if (cur.isBusy || cur.isScanning) {
            appendLog(LogLevel.WARN, "scan", "転送または走査中のため重複検出を実行できません")
            return
        }
        val policyObj = try { JSONObject(policyJson) } catch (_: Throwable) { JSONObject() }
        val keepStrategy = policyObj.optString("keepStrategy", "oldest")
        val skipHidden = policyObj.optBoolean("skipHiddenFiles", true)
        val folderName = cur.folderName
        val currentRole = cur.role
        val rootKey = activeTreeUri?.toString()

        manualDedupeJob?.cancel()
        manualDedupeJob = scope.launch(Dispatchers.IO) {
            try {
                _uiState.update {
                    it.copy(
                        localDedupeScanning = true,
                        localDedupeDeleting = false,
                        localDedupeProgress = "サイズ一致ファイルを検索中..."
                    )
                }
                val snapshot = localFiles.filter { f ->
                    f.size > 0L && (!skipHidden || !DiffAndTreeEngine.isHiddenRelativePath(f.relativePath))
                }
                val bySize = snapshot.groupBy { it.size }.filterValues { it.size >= 2 }
                val candidates = bySize.values.flatten()

                var cacheHits = 0
                var hashedCount = 0
                val newlyHashedEntries = ArrayList<HashCacheEntryInput>()
                val byHash = LinkedHashMap<String, MutableList<FileEntryMeta>>()

                for (idx in candidates.indices) {
                    if (!isActive) return@launch
                    val f = candidates[idx]
                    if (idx % 8 == 0 || idx == candidates.lastIndex) {
                        _uiState.update {
                            it.copy(localDedupeProgress = "ハッシュ照合中 (${idx + 1}/${candidates.size})")
                        }
                    }
                    var sha = f.hash
                    if (!sha.isNullOrEmpty()) {
                        cacheHits++
                    } else {
                        try {
                            val (_, computed) = engine.computeSha256Direct(f.relativePath, directPool, f.size) { !isActive }
                            if (computed.isNotEmpty()) {
                                sha = computed
                                hashedCount++
                                localFilesByPath[f.relativePath]?.let { existing ->
                                    localFilesByPath[f.relativePath] = existing.copy(hash = computed)
                                }
                                newlyHashedEntries.add(
                                    HashCacheEntryInput(
                                        relativePath = f.relativePath,
                                        size = f.size,
                                        lastModified = f.lastModified,
                                        sha256 = computed
                                    )
                                )
                            }
                        } catch (_: Throwable) {
                            continue
                        }
                    }
                    if (!sha.isNullOrEmpty()) {
                        byHash.getOrPut(sha) { ArrayList(2) }.add(f.copy(hash = sha))
                    }
                }

                if (newlyHashedEntries.isNotEmpty()) {
                    localFiles = localFilesByPath.values.sortedBy { it.relativePath }
                    persistHashCacheEntriesAsync(
                        role = currentRole,
                        rootFolder = rootKey,
                        rootFolderName = folderName,
                        entries = newlyHashedEntries
                    )
                }

                val clusterObjs = ArrayList<JSONObject>()
                for ((sha, entries) in byHash) {
                    if (entries.size < 2) continue
                    val sorted = sortDuplicateEntries(entries, keepStrategy)
                    val keeper = sorted.first()
                    val size = keeper.size
                    val reclaimable = size * (sorted.size - 1)
                    val entriesArr = JSONArray()
                    for ((idx, item) in sorted.withIndex()) {
                        val slash = item.relativePath.lastIndexOf('/')
                        val folderPath = if (slash > 0) item.relativePath.substring(0, slash) else ""
                        val fileName = if (slash >= 0) item.relativePath.substring(slash + 1) else item.relativePath
                        entriesArr.put(JSONObject().apply {
                            put("relativePath", item.relativePath)
                            put("folderPath", folderPath)
                            put("fileName", fileName)
                            put("size", item.size)
                            put("lastModified", item.lastModified)
                            put("isKeeper", idx == 0)
                        })
                    }
                    clusterObjs.add(JSONObject().apply {
                        put("groupId", "$sha:$size")
                        put("hash", sha)
                        put("size", size)
                        put("reclaimableBytes", reclaimable)
                        put("keeperPath", keeper.relativePath)
                        put("entries", entriesArr)
                    })
                }
                clusterObjs.sortByDescending { it.optLong("reclaimableBytes", 0L) }

                synchronized(localDedupeLock) {
                    lastLocalDedupeClusters = clusterObjs
                    lastLocalDedupeStats = intArrayOf(snapshot.size, candidates.size, cacheHits, hashedCount)
                }
                val hashCacheTotal = localFilesByPath.values.count { !it.hash.isNullOrEmpty() }

                if (autoDelete && clusterObjs.isNotEmpty()) {
                    executeNativeDuplicateDeletionInternal(
                        engine = engine,
                        role = currentRole,
                        rootKey = rootKey,
                        folderName = folderName,
                        selectedPathSet = null,
                        hashCacheTotal = hashCacheTotal
                    )
                } else {
                    val reportJson = JSONObject().apply {
                        put("id", UUID.randomUUID().toString())
                        put("scannedAt", System.currentTimeMillis())
                        put("rootFolderName", folderName)
                        put("totalFilesScanned", snapshot.size)
                        put("sizeMatchedCandidates", candidates.size)
                        put("cacheHits", cacheHits)
                        put("hashedCount", hashedCount)
                        put("duplicateGroupCount", clusterObjs.size)
                        put("deletedCount", 0)
                        put("reclaimedBytes", 0L)
                        put("failedPaths", JSONArray())
                        put("deletedItems", JSONArray())
                        put("dryRun", true)
                    }.toString()
                    val clustersJson = JSONArray().apply {
                        for (c in clusterObjs) put(c)
                    }.toString()
                    _uiState.update {
                        it.copy(
                            localDedupeScanning = false,
                            localDedupeDeleting = false,
                            localDedupeProgress = "",
                            localDedupeClustersJson = clustersJson,
                            localDedupeLastReportJson = reportJson,
                            localDedupeRevision = it.localDedupeRevision + 1,
                            localHashCacheCount = hashCacheTotal
                        )
                    }
                    appendLog(
                        LogLevel.INFO,
                        "scan",
                        "重複検出完了: ${clusterObjs.size}グループ (候補:${candidates.size}件 / キャッシュ一致:${cacheHits}件)"
                    )
                }
            } catch (t: Throwable) {
                appendLog(LogLevel.ERROR, "scan", "重複検出エラー: ${t.message ?: t.javaClass.simpleName}")
                _uiState.update {
                    it.copy(
                        localDedupeScanning = false,
                        localDedupeDeleting = false,
                        localDedupeProgress = ""
                    )
                }
            }
        }
    }

    fun deleteLocalDuplicateFilesJson(pathsJson: String) {
        val engine = safEngine ?: return
        val cur = _uiState.value
        if (cur.isBusy || cur.isScanning) return
        val selectedSet: Set<String>? = try {
            val arr = JSONArray(pathsJson)
            if (arr.length() == 0) {
                null
            } else {
                HashSet<String>(arr.length()).apply {
                    for (i in 0 until arr.length()) {
                        val s = arr.optString(i)
                        if (s.isNotEmpty()) add(s)
                    }
                }.takeIf { it.isNotEmpty() }
            }
        } catch (_: Throwable) {
            null
        }

        manualDedupeJob?.cancel()
        manualDedupeJob = scope.launch(Dispatchers.IO) {
            try {
                val hashCacheTotal = localFilesByPath.values.count { !it.hash.isNullOrEmpty() }
                executeNativeDuplicateDeletionInternal(
                    engine = engine,
                    role = cur.role,
                    rootKey = activeTreeUri?.toString(),
                    folderName = cur.folderName,
                    selectedPathSet = selectedSet,
                    hashCacheTotal = hashCacheTotal
                )
            } catch (t: Throwable) {
                appendLog(LogLevel.ERROR, "scan", "重複削除エラー: ${t.message ?: t.javaClass.simpleName}")
                _uiState.update {
                    it.copy(
                        localDedupeScanning = false,
                        localDedupeDeleting = false,
                        localDedupeProgress = ""
                    )
                }
            }
        }
    }

    private fun sortDuplicateEntries(
        entries: List<FileEntryMeta>,
        keepStrategy: String
    ): List<FileEntryMeta> {
        return entries.sortedWith(Comparator { a, b ->
            val depthA = a.relativePath.count { it == '/' } + 1
            val depthB = b.relativePath.count { it == '/' } + 1
            val lenA = a.relativePath.length
            val lenB = b.relativePath.length
            when (keepStrategy) {
                "newest" -> {
                    if (a.lastModified != b.lastModified) b.lastModified.compareTo(a.lastModified)
                    else if (depthA != depthB) depthA.compareTo(depthB)
                    else if (lenA != lenB) lenA.compareTo(lenB)
                    else a.relativePath.compareTo(b.relativePath)
                }
                "shallowest" -> {
                    if (depthA != depthB) depthA.compareTo(depthB)
                    else if (lenA != lenB) lenA.compareTo(lenB)
                    else if (a.lastModified != b.lastModified) a.lastModified.compareTo(b.lastModified)
                    else a.relativePath.compareTo(b.relativePath)
                }
                else -> {
                    if (a.lastModified != b.lastModified) a.lastModified.compareTo(b.lastModified)
                    else if (depthA != depthB) depthA.compareTo(depthB)
                    else if (lenA != lenB) lenA.compareTo(lenB)
                    else a.relativePath.compareTo(b.relativePath)
                }
            }
        })
    }

    private fun executeNativeDuplicateDeletionInternal(
        engine: StorageSafEngine,
        role: DeviceRole,
        rootKey: String?,
        folderName: String,
        selectedPathSet: Set<String>?,
        hashCacheTotal: Int
    ) {
        val (clustersSnapshot, statsSnapshot) = synchronized(localDedupeLock) {
            lastLocalDedupeClusters.toList() to lastLocalDedupeStats.copyOf()
        }
        if (clustersSnapshot.isEmpty()) {
            _uiState.update {
                it.copy(localDedupeScanning = false, localDedupeDeleting = false, localDedupeProgress = "")
            }
            return
        }

        _uiState.update {
            it.copy(
                localDedupeScanning = false,
                localDedupeDeleting = true,
                localDedupeProgress = "重複ファイルを削除中..."
            )
        }

        val deletedPaths = ArrayList<String>()
        val failedPaths = ArrayList<String>()
        val deletedItemsArr = JSONArray()
        var reclaimedBytes = 0L
        val remainingClusters = ArrayList<JSONObject>()

        for (cluster in clustersSnapshot) {
            val keeperPath = cluster.optString("keeperPath", "")
            val hash = cluster.optString("hash", "")
            val entriesArr = cluster.optJSONArray("entries") ?: continue
            val keptEntriesArr = JSONArray()

            for (i in 0 until entriesArr.length()) {
                val entry = entriesArr.optJSONObject(i) ?: continue
                val rel = entry.optString("relativePath", "")
                val isKeeper = entry.optBoolean("isKeeper", false) || rel == keeperPath
                val size = entry.optLong("size", 0L)
                val shouldDelete = !isKeeper &&
                    rel.isNotEmpty() &&
                    (selectedPathSet == null || selectedPathSet.contains(rel))

                if (shouldDelete) {
                    val ok = try { engine.deleteRelativeFile(rel) } catch (_: Throwable) { false }
                    if (ok) {
                        localFilesByPath.remove(rel)
                        if (role == DeviceRole.RECEIVER) destManifest.remove(rel)
                        deletedPaths.add(rel)
                        reclaimedBytes += size
                        deletedItemsArr.put(JSONObject().apply {
                            put("deletedPath", rel)
                            put("keptPath", keeperPath)
                            put("size", size)
                            put("hash", hash)
                        })
                    } else {
                        failedPaths.add(rel)
                        keptEntriesArr.put(entry)
                    }
                } else {
                    keptEntriesArr.put(entry)
                }
            }

            if (keptEntriesArr.length() >= 2) {
                val clusterSize = cluster.optLong("size", 0L)
                remainingClusters.add(JSONObject().apply {
                    put("groupId", cluster.optString("groupId"))
                    put("hash", hash)
                    put("size", clusterSize)
                    put("reclaimableBytes", clusterSize * (keptEntriesArr.length() - 1))
                    put("keeperPath", keeperPath)
                    put("entries", keptEntriesArr)
                })
            }
        }

        if (deletedPaths.isNotEmpty()) {
            deleteHashCacheEntriesAsync(role, rootKey, deletedPaths)
            val nextList = localFilesByPath.values.sortedBy { it.relativePath }
            localFiles = nextList
            val nextTotal = nextList.sumOf { it.size }
            localTotalBytes.set(nextTotal)
            val ver = localVersionGen.incrementAndGet()
            val delSet = deletedPaths.toHashSet()
            if (role == DeviceRole.RECEIVER) {
                scope.launch {
                    try { engine.writeManifest(destManifest) } catch (_: Throwable) {}
                }
            }
            _uiState.update { state ->
                val nextSenderGroups = state.senderDuplicateGroups.mapNotNull { g ->
                    if (delSet.contains(g.keepFile.relativePath)) null
                    else {
                        val rem = g.candidates.filterNot { delSet.contains(it.entry.relativePath) }
                        if (rem.isEmpty()) null else g.copy(candidates = rem)
                    }
                }
                val nextReceiverGroups = state.receiverDuplicateGroups.mapNotNull { g ->
                    val rem = g.entries.filterNot { delSet.contains(it.entry.relativePath) }
                    if (rem.size < 2) null else g.copy(entries = rem)
                }
                state.copy(
                    scannedCount = nextList.size,
                    scannedTotalBytes = nextTotal,
                    localFilesVersion = ver,
                    localFolders = DiffAndTreeEngine.buildFolderSummaries(nextList),
                    senderDuplicateGroups = nextSenderGroups,
                    receiverDuplicateGroups = nextReceiverGroups
                )
            }
            sendLocalTree()
            sendPeerUpdate()
        }

        synchronized(localDedupeLock) {
            lastLocalDedupeClusters = remainingClusters
        }

        val reportJson = JSONObject().apply {
            put("id", UUID.randomUUID().toString())
            put("scannedAt", System.currentTimeMillis())
            put("rootFolderName", folderName)
            put("totalFilesScanned", statsSnapshot.getOrElse(0) { 0 })
            put("sizeMatchedCandidates", statsSnapshot.getOrElse(1) { 0 })
            put("cacheHits", statsSnapshot.getOrElse(2) { 0 })
            put("hashedCount", statsSnapshot.getOrElse(3) { 0 })
            put("duplicateGroupCount", clustersSnapshot.size)
            put("deletedCount", deletedPaths.size)
            put("reclaimedBytes", reclaimedBytes)
            put("failedPaths", JSONArray(failedPaths))
            put("deletedItems", deletedItemsArr)
            put("dryRun", false)
        }.toString()

        val clustersJson = JSONArray().apply {
            for (c in remainingClusters) put(c)
        }.toString()

        _uiState.update {
            it.copy(
                localDedupeScanning = false,
                localDedupeDeleting = false,
                localDedupeProgress = "",
                localDedupeClustersJson = clustersJson,
                localDedupeLastReportJson = reportJson,
                localDedupeRevision = it.localDedupeRevision + 1,
                localHashCacheCount = (hashCacheTotal - deletedPaths.size).coerceAtLeast(0)
            )
        }
        val mb = reclaimedBytes / (1024.0 * 1024.0)
        appendLog(
            if (failedPaths.isEmpty()) LogLevel.SUCCESS else LogLevel.WARN,
            "scan",
            "重複ファイル削除完了: ${deletedPaths.size}件削除 (${String.format(Locale.US, "%.1f", mb)} MB解放 / 失敗:${failedPaths.size}件)"
        )
    }

    fun exportAndOpenDestFile(relativePath: String): Pair<Uri?, String?> {
        val engine = safEngine ?: return null to "フォルダが選択されていません"
        val cleanName = relativePath.substringAfterLast('/').ifEmpty { "file" }
        val ext = cleanName.substringAfterLast('.', "").lowercase()
        val mime = URLConnection.guessContentTypeFromName(cleanName) ?: when (ext) {
            "jpg", "jpeg" -> "image/jpeg"
            "png" -> "image/png"
            "webp" -> "image/webp"
            "mp4" -> "video/mp4"
            "pdf" -> "application/pdf"
            "txt", "log", "json", "md" -> "text/plain"
            else -> "application/octet-stream"
        }
        return try {
            val values = ContentValues().apply {
                put(MediaStore.Downloads.DISPLAY_NAME, cleanName)
                put(MediaStore.Downloads.MIME_TYPE, mime)
                put(MediaStore.Downloads.RELATIVE_PATH, "${Environment.DIRECTORY_DOWNLOADS}/SyncBridge")
            }
            val resolver = appContext.contentResolver
            val outUri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, values)
                ?: return null to "ダウンロード領域への保存に失敗しました"
            val (handle, channel) = engine.openReadChannel(relativePath)
            handle.use {
                resolver.openOutputStream(outUri)?.use { out: OutputStream ->
                    val pooled = directPool.acquire(1024 * 1024)
                    try {
                        val buf: ByteBuffer = pooled.buffer
                        val scratch = ByteArray(1024 * 1024)
                        while (true) {
                            buf.clear()
                            val n = channel.read(buf)
                            if (n <= 0) break
                            buf.flip()
                            val len = buf.remaining()
                            buf.get(scratch, 0, len)
                            out.write(scratch, 0, len)
                        }
                        out.flush()
                    } finally {
                        pooled.release()
                    }
                } ?: return null to "出力ストリームを開けません"
            }
            appendLog(LogLevel.SUCCESS, "sync", "ファイルを Downloads/SyncBridge へ保存しました: $cleanName")
            outUri to mime
        } catch (t: Throwable) {
            appendLog(LogLevel.ERROR, "sync", "ファイル取得エラー ($relativePath): ${t.message}")
            null to (t.message ?: "取得エラー")
        }
    }

    private fun saveOrUpdateProfile(
        role: DeviceRole,
        folderName: String,
        treeUriString: String,
        fileCount: Int,
        totalBytes: Long,
        preferredId: String? = null
    ): String {
        val current = _uiState.value.savedProfiles.toMutableList()
        val idx = current.indexOfFirst {
            (preferredId != null && it.id == preferredId) || (it.role == role && it.treeUriString == treeUriString)
        }
        val now = System.currentTimeMillis()
        val id = if (idx >= 0) current[idx].id else UUID.randomUUID().toString()
        val entry = SavedFolderProfile(
            id = id,
            role = role,
            folderName = folderName,
            treeUriString = treeUriString,
            lastSyncAt = now,
            lastFileCount = fileCount,
            lastTotalBytes = totalBytes,
            createdAt = if (idx >= 0 && current[idx].createdAt > 0L) current[idx].createdAt else now,
            lastPeerName = _uiState.value.partnerPeer?.deviceName ?: if (idx >= 0) current[idx].lastPeerName else null
        )
        if (idx >= 0) current[idx] = entry else current.add(0, entry)
        val trimmed = current.take(32)
        persistence.saveProfiles(trimmed)
        _uiState.update { it.copy(savedProfiles = trimmed) }
        sendAvailableFolders()
        return id
    }

    private fun recordCoupledDevice(partnerName: String) {
        val selfName = _uiState.value.deviceName.trim()
        if (selfName.isEmpty() || partnerName.isBlank()) return
        val existing = _uiState.value.coupledDevices.toMutableList()
        existing.removeAll { it.selfDeviceName == selfName && it.partnerDeviceName == partnerName.trim() }
        existing.add(0, CoupledDeviceEntry(selfName, partnerName.trim(), System.currentTimeMillis()))
        val trimmed = existing.take(12)
        persistence.saveCoupledDevices(trimmed)
        _uiState.update { it.copy(coupledDevices = trimmed) }
    }

    private fun rebuildDiscoveredPeers() {
        val lan = lanPeersCache
        val relay = if (_uiState.value.relayEnabled) relayPeersCache else emptyList()
        val lanDeviceIds = lan.mapNotNull { it.deviceId }.toSet()

        val merged = ArrayList<PeerInfo>(lan.size + relay.size)
        merged.addAll(lan)
        for (rp in relay) {
            if (rp.deviceId != null && lanDeviceIds.contains(rp.deviceId)) {
                continue
            }
            merged.add(rp)
        }
        _uiState.update { it.copy(discoveredPeers = merged) }
        maybeAutoConnectCoupledPeer(merged)
    }

    private fun maybeAutoConnectCoupledPeer(peers: List<PeerInfo>) {
        val state = _uiState.value
        if (!state.autoCoupleEnabled) return
        if (state.sessionId != null || state.incomingRequestId != null || state.outgoingTargetName != null) return
        if (activeControlTransport != ActiveControlTransport.NONE) return

        val selfName = state.deviceName.trim()
        if (selfName.isEmpty()) return
        val coupled = state.coupledDevices.filter { it.selfDeviceName == selfName }
        if (coupled.isEmpty()) return

        val nameCounts = peers.groupingBy { it.deviceName.trim() }.eachCount()
        val now = System.currentTimeMillis()

        for (peer in peers) {
            val partnerName = peer.deviceName.trim()
            if (peer.busy) continue
            if (suppressedAutoPairDevices.contains(partnerName)) continue
            if (!coupled.any { it.partnerDeviceName == partnerName }) continue

            if ((nameCounts[partnerName] ?: 0) > 1) {
                val lastWarn = duplicateWarnedAt[partnerName] ?: 0L
                if (now - lastWarn > 15_000L) {
                    duplicateWarnedAt[partnerName] = now
                    appendLog(
                        LogLevel.WARN,
                        "pair",
                        "同名の端末「$partnerName」が複数見つかったため自動接続を保留しました（手動で接続してください）"
                    )
                }
                continue
            }

            if (peer.transport == PeerTransport.P2P_LAN) {
                if (!isValidWsHostPort(peer.host, peer.port)) continue
                val firstSeen = p2pPeerFirstSeenAt.putIfAbsent(peer.id, now) ?: now
                // Deterministic tie-breaker: let the lexicographically smaller deviceId initiate first
                // to avoid simultaneous mutual P2P connect collisions on startup.
                val peerDevId = peer.deviceId
                if (peerDevId != null && peerDevId.isNotEmpty() && deviceId > peerDevId && now - firstSeen < 4_000L) {
                    continue
                }
            }

            val attemptKey = "${peer.id}::$partnerName"
            val lastAttempt = autoVerifyAttemptedAt[attemptKey] ?: 0L
            if (now - lastAttempt < 10_000L) continue
            autoVerifyAttemptedAt[attemptKey] = now

            if (peer.transport == PeerTransport.P2P_LAN && isValidWsHostPort(peer.host, peer.port)) {
                initiateP2pClientConnection(peer, isAutoConnect = true)
            } else if (state.relayEnabled && state.wsConnected) {
                controlWs?.send(JSONObject().apply {
                    put("type", "pair:auto-connect")
                    put("targetPeerId", peer.id)
                    put("selfDeviceName", selfName)
                    put("expectedPartnerName", partnerName)
                }.toString())
            }
            break
        }
    }

    fun requestPair(targetPeerId: String) {
        val target = _uiState.value.discoveredPeers.find { it.id == targetPeerId }
        if (target != null) {
            suppressedAutoPairDevices.remove(target.deviceName.trim())
        }
        if (target != null && target.transport == PeerTransport.P2P_LAN && isValidWsHostPort(target.host, target.port)) {
            initiateP2pClientConnection(target, isAutoConnect = false)
            return
        }
        if (!_uiState.value.relayEnabled || !_uiState.value.wsConnected) {
            _uiState.update { it.copy(pairError = "P2Pで検出された相手のみ接続可能です（Web版等は中継設定を有効化してください）") }
            return
        }
        val reqId = UUID.randomUUID().toString()
        _uiState.update {
            it.copy(
                outgoingRequestId = reqId,
                outgoingTargetPeer = target,
                outgoingTargetName = target?.deviceName,
                pairError = null
            )
        }
        controlWs?.send(JSONObject().apply {
            put("type", "pair:request")
            put("targetPeerId", targetPeerId)
        }.toString())
    }

    private fun initiateP2pClientConnection(peer: PeerInfo, isAutoConnect: Boolean) {
        val host = peer.host?.trim()
        val port = peer.port
        if (!isValidWsHostPort(host, port)) {
            if (!isAutoConnect) {
                _uiState.update { it.copy(pairError = "相手端末のIPアドレス情報が無効です ($host:$port)") }
            }
            appendLog(LogLevel.WARN, "p2p", "P2P接続スキップ: 無効な接続先 ($host:$port)")
            return
        }
        val validHost = host!!
        val validPort = port!!

        val prevWs: WebSocket?
        val attemptId: Long
        synchronized(p2pSessionLock) {
            if (_uiState.value.sessionId != null || activeControlTransport == ActiveControlTransport.P2P_HOST) {
                return
            }
            attemptId = p2pClientAttemptGen.incrementAndGet()
            prevWs = p2pControlWs
            p2pControlWs = null
            activeP2pTargetHost = validHost
            activeP2pTargetPort = validPort
            activeControlTransport = ActiveControlTransport.P2P_CLIENT
        }
        try {
            prevWs?.close(1000, "reconnect")
        } catch (_: Throwable) {
        }

        if (!isAutoConnect) {
            _uiState.update {
                it.copy(
                    outgoingRequestId = "p2p-req-${peer.id}",
                    outgoingTargetPeer = peer,
                    outgoingTargetName = peer.deviceName,
                    pairError = null
                )
            }
            appendLog(LogLevel.INFO, "p2p", "P2P直接接続を要求中: ${peer.deviceName} ($validHost:$validPort)")
        } else {
            appendLog(LogLevel.INFO, "p2p", "カップリング済み端末へP2P自動接続を試行: ${peer.deviceName} ($validHost:$validPort)")
        }

        try {
            val req = Request.Builder().url("ws://$validHost:$validPort/ws").build()
            val ws = httpClient.newWebSocket(req, object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    val isCurrent = synchronized(p2pSessionLock) {
                        if (p2pClientAttemptGen.get() == attemptId && activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                            p2pControlWs = webSocket
                            true
                        } else {
                            false
                        }
                    }
                    if (!isCurrent) {
                        webSocket.close(1000, "superseded")
                        return
                    }
                    try {
                        val hello = JSONObject().apply {
                            put("type", "p2p:hello")
                            put(
                                "peer",
                                buildSelfPeerInfo(
                                    PeerTransport.P2P_LAN,
                                    p2pNode.getLocalIpv4Address(),
                                    p2pNode.listeningPort
                                ).toJson()
                            )
                            put("pairMode", if (isAutoConnect) "auto" else "manual")
                            put("selfDeviceName", _uiState.value.deviceName.trim())
                            put("expectedPartnerName", peer.deviceName.trim())
                        }
                        webSocket.send(hello.toString())
                    } catch (t: Throwable) {
                        appendLog(LogLevel.ERROR, "p2p", "P2P挨拶送信エラー: ${t.message ?: t.javaClass.simpleName}")
                    }
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    if (p2pClientAttemptGen.get() != attemptId || activeControlTransport != ActiveControlTransport.P2P_CLIENT) return
                    handleControlJson(text, fromP2p = true, p2pConnId = null)
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    webSocket.close(1000, null)
                    handleP2pClientDisconnected(attemptId)
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    handleP2pClientDisconnected(attemptId)
                }

                override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                    val isCurrent = p2pClientAttemptGen.get() == attemptId && activeControlTransport == ActiveControlTransport.P2P_CLIENT
                    val wasPaired = isCurrent && _uiState.value.sessionId != null && _uiState.value.transportMode == PeerTransport.P2P_LAN
                    handleP2pClientDisconnected(attemptId)
                    if (isCurrent && (!isAutoConnect || wasPaired)) {
                        _uiState.update {
                            it.copy(pairError = "P2P直接接続エラー: ${t.message ?: "接続失敗"}")
                        }
                    }
                }
            })
            synchronized(p2pSessionLock) {
                if (p2pClientAttemptGen.get() == attemptId && activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                    p2pControlWs = ws
                } else {
                    try {
                        ws.close(1000, "superseded")
                    } catch (_: Throwable) {
                    }
                }
            }
        } catch (t: Throwable) {
            synchronized(p2pSessionLock) {
                if (p2pClientAttemptGen.get() == attemptId && activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                    p2pClientAttemptGen.incrementAndGet()
                    p2pControlWs = null
                    activeControlTransport = ActiveControlTransport.NONE
                    activeP2pTargetHost = null
                    activeP2pTargetPort = null
                }
            }
            if (!isAutoConnect) {
                _uiState.update {
                    it.copy(
                        outgoingRequestId = null,
                        outgoingTargetPeer = null,
                        outgoingTargetName = null,
                        pairError = "P2P接続初期化エラー: ${t.message ?: t.javaClass.simpleName}"
                    )
                }
            }
            appendLog(LogLevel.ERROR, "p2p", "P2P接続初期化エラー: ${t.message ?: t.javaClass.simpleName}")
        }
    }

    private fun handleP2pClientDisconnected(attemptId: Long? = null) {
        val shouldClear: Boolean
        synchronized(p2pSessionLock) {
            if (attemptId != null && p2pClientAttemptGen.get() != attemptId) {
                return
            }
            shouldClear = activeControlTransport == ActiveControlTransport.P2P_CLIENT
            p2pControlWs = null
            activeP2pTargetHost = null
            activeP2pTargetPort = null
            if (shouldClear) {
                p2pClientAttemptGen.incrementAndGet()
                activeControlTransport = ActiveControlTransport.NONE
            }
        }
        if (shouldClear) {
            if (_uiState.value.sessionId != null) {
                clearSessionState("相手端末から切断されました")
            } else {
                _uiState.update {
                    it.copy(outgoingRequestId = null, outgoingTargetPeer = null, outgoingTargetName = null)
                }
            }
        }
    }

    private fun handleP2pHostControlClosed(connId: String) {
        val pending = pendingP2pRequests.remove(connId)
        if (pending != null && _uiState.value.incomingRequestId == "p2p:$connId") {
            _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
        }
        if (activeControlTransport == ActiveControlTransport.P2P_HOST && activeP2pHostConnId == connId) {
            activeP2pHostConnId = null
            activeControlTransport = ActiveControlTransport.NONE
            if (_uiState.value.sessionId != null) {
                clearSessionState("相手端末から切断されました")
            }
        }
    }

    fun cancelOutgoingPair(@Suppress("UNUSED_PARAMETER") requestId: String? = null) {
        if (activeControlTransport == ActiveControlTransport.P2P_CLIENT && _uiState.value.sessionId == null) {
            p2pControlWs?.send(JSONObject().put("type", "pair:cancel-request").toString())
            p2pControlWs?.close(1000, "cancelled")
            p2pControlWs = null
            activeControlTransport = ActiveControlTransport.NONE
        } else if (_uiState.value.wsConnected) {
            controlWs?.send(JSONObject().apply {
                put("type", "pair:cancel-request")
                _uiState.value.outgoingRequestId?.let { put("requestId", it) }
            }.toString())
        }
        _uiState.update {
            it.copy(
                outgoingRequestId = null,
                outgoingTargetPeer = null,
                outgoingTargetName = null,
                pairError = null
            )
        }
    }

    fun respondPairRequest(requestId: String?, accept: Boolean) {
        val reqId = requestId?.takeIf { it.isNotEmpty() } ?: _uiState.value.incomingRequestId ?: return
        if (reqId.startsWith("p2p:")) {
            val connId = reqId.removePrefix("p2p:")
            val sender = pendingP2pRequests.remove(connId)
            _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
            if (accept && sender != null) {
                suppressedAutoPairDevices.remove(sender.deviceName.trim())
                acceptP2pHostSession(connId, sender)
            } else {
                p2pNode.sendHostControlJson(
                    connId,
                    JSONObject().apply {
                        put("type", "pair:rejected")
                        put("reason", "相手端末が接続を拒否しました")
                    }
                )
                p2pNode.closeHostControlConnection(connId)
            }
            return
        }

        controlWs?.send(JSONObject().apply {
            put("type", "pair:respond")
            put("requestId", reqId)
            put("accept", accept)
        }.toString())
        _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
    }

    private fun acceptP2pHostSession(connId: String, partner: PeerInfo) {
        val oldClientWs: WebSocket?
        synchronized(p2pSessionLock) {
            if (_uiState.value.sessionId != null) {
                p2pNode.closeHostControlConnection(connId)
                return
            }
            p2pClientAttemptGen.incrementAndGet()
            oldClientWs = p2pControlWs
            p2pControlWs = null
            activeP2pTargetHost = null
            activeP2pTargetPort = null
            activeControlTransport = ActiveControlTransport.P2P_HOST
            activeP2pHostConnId = connId
        }
        try {
            oldClientWs?.close(1000, "promoted_to_host")
        } catch (_: Throwable) {
        }

        val newSessionId = "p2p-${UUID.randomUUID()}"
        val selfPeer = buildSelfPeerInfo(
            PeerTransport.P2P_LAN,
            p2pNode.getLocalIpv4Address(),
            p2pNode.listeningPort
        )
        // Deterministically resolve same-role conflicts at session setup so both peers never ping-pong roles
        val resolvedPartner = if (partner.role == selfPeer.role) {
            partner.copy(role = selfPeer.role.toggled())
        } else {
            partner
        }
        laneManager.attachHostLaneBridge(p2pNode.hostDataLaneBridge)

        val stateMsg = JSONObject().apply {
            put("type", "pair:state")
            put("sessionId", newSessionId)
            put("selfId", resolvedPartner.id)
            put("transport", PeerTransport.P2P_LAN.name)
            put("peers", JSONArray().apply {
                put(selfPeer.toJson())
                put(resolvedPartner.toJson())
            })
        }
        p2pNode.sendHostControlJson(connId, stateMsg)

        recordCoupledDevice(resolvedPartner.deviceName)
        _uiState.update {
            it.copy(
                sessionId = newSessionId,
                partnerPeer = resolvedPartner,
                transportMode = PeerTransport.P2P_LAN,
                remoteFolderName = resolvedPartner.folderName ?: "",
                outgoingRequestId = null,
                outgoingTargetPeer = null,
                outgoingTargetName = null,
                pairError = null
            )
        }
        p2pNode.updateSelfState(buildSelfBeaconState())
        appendLog(LogLevel.SUCCESS, "p2p", "P2P直接セッション確立 (2並列共有レーン待機): ${resolvedPartner.deviceName}")
        sendLocalTree()
        maybeTriggerAutoTransfer()
    }

    fun leavePair() {
        val partnerName = _uiState.value.partnerPeer?.deviceName?.trim()
        if (!partnerName.isNullOrEmpty()) {
            suppressedAutoPairDevices.add(partnerName)
        }
        sendControlJson(JSONObject().put("type", "pair:leave"))
        if (activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
            p2pControlWs?.close(1000, "leave")
            p2pControlWs = null
        } else if (activeControlTransport == ActiveControlTransport.P2P_HOST) {
            p2pNode.closeHostControlConnection(activeP2pHostConnId)
            activeP2pHostConnId = null
        }
        activeControlTransport = ActiveControlTransport.NONE
        clearSessionState("待機中")
    }

    private fun clearSessionState(phaseLabel: String) {
        lastTreeSentKey = ""
        lastTreeSentAtMs = 0L
        lastReceiverHeartbeatAtMs = 0L
        lastStallProbeSentAtMs = 0L
        lastStallWarnLogAtMs = 0L
        lastReceiverStallLogAtMs = 0L
        stallRecoveryRounds = 0
        lastLaneReconnectAttemptAtMs = 0L
        txPipeline?.cancel()
        rxPipeline?.reset("")
        laneManager.disconnect()
        SyncForegroundService.stop(appContext)
        remoteFilesByPath.clear()
        remoteFilesList = emptyList()
        val rVer = remoteVersionGen.incrementAndGet()
        _uiState.update {
            it.copy(
                sessionId = null,
                partnerPeer = null,
                transportMode = null,
                remoteFolderName = "",
                remoteSavedFolders = emptyList(),
                remoteFolders = emptyList(),
                remoteFilesVersion = rVer,
                remotePhase = null,
                remoteActivePaths = emptyList(),
                localActivePaths = emptyList(),
                outgoingRequestId = null,
                outgoingTargetPeer = null,
                outgoingTargetName = null,
                isBusy = false,
                progressPhase = "idle",
                phase = phaseLabel
            )
        }
        p2pNode.updateSelfState(buildSelfBeaconState())
    }

    private fun parseSyncScope(scopeJson: String?): SyncScope? {
        if (scopeJson.isNullOrBlank()) return null
        return try {
            val obj = JSONObject(scopeJson)
            val arr = obj.optJSONArray("selectedFolderPaths") ?: JSONArray()
            val folders = List(arr.length()) { idx -> arr.optString(idx) }.filter { it.isNotEmpty() }
            val prefix = obj.optString("targetDestPrefix", "")
            SyncScope(folders, prefix)
        } catch (_: Throwable) {
            null
        }
    }

    fun analyzeDiffJson(scopeJson: String?) {
        previewDiff(parseSyncScope(scopeJson))
    }

    fun startSyncJson(scopeJson: String?, isManual: Boolean) {
        startSync(parseSyncScope(scopeJson), manual = isManual)
    }

    private fun requestRemoteDestHashes(paths: List<String>): Map<String, String> {
        if (paths.isEmpty()) return emptyMap()
        val reqId = UUID.randomUUID().toString()
        val future = CompletableFuture<Map<String, String>>()
        destHashesWaiters[reqId] = future
        sendControlJson(JSONObject().apply {
            put("type", "sync:request-dest-hashes")
            put("requestId", reqId)
            put("paths", JSONArray(paths))
        })
        return try {
            future.get(120, TimeUnit.SECONDS)
        } catch (_: Throwable) {
            destHashesWaiters.remove(reqId)
            emptyMap()
        }
    }

    private fun resolveDiffPlanWithHashComparison(scopeOverride: SyncScope?): DiffSummary {
        var result = DiffAndTreeEngine.computeDifferentialPlanWithAmbiguous(
            sourceFiles = localFiles,
            destFiles = remoteFilesByPath.values.toList(),
            destManifest = remoteManifest,
            options = _uiState.value.options,
            scope = scopeOverride
        )
        val ambiguous = result.ambiguousPaths
        val engine = safEngine
        if (ambiguous.isNotEmpty() && engine != null) {
            _uiState.update {
                it.copy(
                    progressPhase = "diffing",
                    phase = "同一サイズファイルの SHA-256 照合中 (${ambiguous.size}件)..."
                )
            }
            emitPhaseUpdate("diffing", "SHA-256 ハッシュ照合中 (${ambiguous.size}件)...")

            val destHashFuture = CompletableFuture.supplyAsync {
                requestRemoteDestHashes(ambiguous)
            }
            // Overlap source SHA-256 calculation on IO pool while waiting on receiver hashes
            val newlyComputedCache = Collections.synchronizedList(ArrayList<HashCacheEntryInput>())
            val hashWorkers = ambiguous.size.coerceIn(1, 3)
            val hashPool = Executors.newFixedThreadPool(hashWorkers) { r ->
                Thread(r, "SyncBridge-PreDiffSha").apply { isDaemon = true }
            }
            val nextIdx = AtomicInteger(0)
            val latch = CountDownLatch(hashWorkers)
            for (w in 0 until hashWorkers) {
                hashPool.execute {
                    try {
                        while (true) {
                            val idx = nextIdx.getAndIncrement()
                            if (idx >= ambiguous.size) break
                            val rel = ambiguous[idx]
                            val cur = localFilesByPath[rel]
                            if (cur != null && cur.hash.isNullOrEmpty()) {
                                try {
                                    val (_, sha) = engine.computeSha256Direct(rel, directPool, cur.size)
                                    localFilesByPath[rel] = cur.copy(hash = sha)
                                    if (sha.isNotEmpty()) {
                                        newlyComputedCache.add(
                                            HashCacheEntryInput(
                                                relativePath = rel,
                                                size = cur.size,
                                                lastModified = cur.lastModified,
                                                sha256 = sha
                                            )
                                        )
                                    }
                                } catch (_: Throwable) {
                                }
                            }
                        }
                    } finally {
                        latch.countDown()
                    }
                }
            }
            try {
                latch.await()
            } finally {
                hashPool.shutdown()
            }

            if (newlyComputedCache.isNotEmpty()) {
                persistHashCacheEntriesAsync(
                    role = DeviceRole.SENDER,
                    rootFolder = activeTreeUri?.toString(),
                    rootFolderName = _uiState.value.folderName,
                    entries = newlyComputedCache.toList()
                )
            }

            val destHashes = try { destHashFuture.get() } catch (_: Throwable) { emptyMap() }
            for ((rel, sha) in destHashes) {
                if (sha.isNotEmpty()) {
                    remoteFilesByPath[rel]?.let { prev ->
                        remoteFilesByPath[rel] = prev.copy(hash = sha)
                    }
                }
            }
            localFiles = localFilesByPath.values.sortedBy { it.relativePath }
            result = DiffAndTreeEngine.computeDifferentialPlanWithAmbiguous(
                sourceFiles = localFiles,
                destFiles = remoteFilesByPath.values.toList(),
                destManifest = remoteManifest,
                options = _uiState.value.options,
                scope = scopeOverride
            )
        }
        return result.summary
    }

    fun previewDiff(scopeOverride: SyncScope? = null) {
        scope.launch {
            try {
                val state = _uiState.value
                if (state.role != DeviceRole.SENDER) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:trigger-diff")
                        if (scopeOverride != null) {
                            put("scope", JSONObject().apply {
                                put("selectedFolderPaths", JSONArray(scopeOverride.selectedFolderPaths))
                                put("targetDestPrefix", scopeOverride.targetDestPrefix)
                            })
                        }
                    })
                    return@launch
                }
                _uiState.update { it.copy(progressPhase = "diffing", phase = "差分解析中...") }
                emitPhaseUpdate("diffing", "差分解析中...")
                if (!ensureDestIndexReady()) {
                    _uiState.update { it.copy(progressPhase = "error", phase = "インデックス取得タイムアウト") }
                    return@launch
                }
                val plan = resolveDiffPlanWithHashComparison(scopeOverride)
                _uiState.update {
                    it.copy(
                        diffSummary = plan,
                        candidateFiles = plan.candidateFiles,
                        progressPhase = "idle",
                        phase = "差分確認完了"
                    )
                }
                emitPhaseUpdate("idle", "差分確認完了")
                appendLog(
                    LogLevel.INFO,
                    "sync",
                    "差分確認: 候補${plan.candidateFiles} / 新規${plan.newCount} / 更新${plan.updatedCount} / スキップ${plan.unchangedCount} / 削除${plan.deletedCount}"
                )
            } catch (t: Throwable) {
                _uiState.update { it.copy(progressPhase = "error", phase = "差分解析エラー") }
                appendLog(LogLevel.ERROR, "sync", "差分解析エラー: ${t.message ?: t.javaClass.simpleName}")
            }
        }
    }

    fun startSync(scopeOverride: SyncScope? = null, manual: Boolean = true) {
        if (manual) autoSyncSuppressed = false
        val state = _uiState.value
        if (state.role != DeviceRole.SENDER) {
            sendControlJson(JSONObject().apply {
                put("type", "sync:trigger-copy")
                if (scopeOverride != null) {
                    put("scope", JSONObject().apply {
                        put("selectedFolderPaths", JSONArray(scopeOverride.selectedFolderPaths))
                        put("targetDestPrefix", scopeOverride.targetDestPrefix)
                    })
                }
            })
            return
        }
        val partner = state.partnerPeer
        if (partner == null || !state.scanDone || state.isScanning || !partner.ready) {
            appendLog(LogLevel.WARN, "sync", "スキャン完了前のため転送を開始できません（双方のフォルダ走査完了後に開始します）")
            return
        }
        if (state.isBusy) return

        scope.launch {
            try {
                _uiState.update {
                    it.copy(
                        isBusy = true,
                        progressPhase = "diffing",
                        phase = "受信先インデックス照合中..."
                    )
                }
                emitPhaseUpdate("diffing", "受信先インデックス照合中...")
                if (!ensureDestIndexReady()) {
                    _uiState.update {
                        it.copy(
                            isBusy = false,
                            progressPhase = "error",
                            phase = "照合タイムアウト"
                        )
                    }
                    emitPhaseUpdate("error", "照合タイムアウト")
                    return@launch
                }
                val plan = resolveDiffPlanWithHashComparison(scopeOverride)
                activePlan = plan
                _uiState.update { it.copy(diffSummary = plan, candidateFiles = plan.candidateFiles) }

                val filesToCopy = plan.items
                    .filter { it.status == DiffStatus.NEW || it.status == DiffStatus.UPDATED }
                    .map { FileEntryMeta(it.relativePath, it.sourceSize, it.sourceLastModified, it.sourceHash) }
                val deletedPaths = plan.items
                    .filter { it.status == DiffStatus.DELETED }
                    .map { it.relativePath }

                val transferId = UUID.randomUUID().toString()
                currentTransferId = transferId
                transferStartedAt = System.currentTimeMillis()
                lastReceiverHeartbeatAtMs = transferStartedAt
                lastStallProbeSentAtMs = 0L
                lastStallWarnLogAtMs = 0L
                lastReceiverStallLogAtMs = 0L
                stallRecoveryRounds = 0
                resetTransferStats(transferStartedAt)
                readStartLogged = false
                ackedPaths.clear()
                txMismatchFailedPaths.clear()
                computedSourceHashes.clear()
                for (f in filesToCopy) {
                    if (!f.hash.isNullOrEmpty()) {
                        computedSourceHashes[f.relativePath] = f.hash
                    }
                }
                appendLog(
                    LogLevel.INFO,
                    "sync",
                    "一括コピー開始: 候補 ${plan.candidateFiles}件 / 実コピー対象 ${filesToCopy.size}件 / ハッシュ一致スキップ ${plan.unchangedCount}件"
                )

                if (deletedPaths.isNotEmpty()) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:delete-files")
                        put("transferId", transferId)
                        put("paths", JSONArray(deletedPaths))
                    })
                }

                sendControlJson(JSONObject().apply {
                    put("type", "sync:start")
                    put("transferId", transferId)
                    put("totalFilesToCopy", filesToCopy.size)
                    put("candidateFiles", plan.candidateFiles)
                    put("skippedFiles", plan.unchangedCount)
                    put("totalBytesToCopy", plan.bytesToTransfer)
                    put("bytesSaved", plan.bytesSaved)
                    put("totalFilesScanned", plan.totalSourceFiles)
                })

                if (filesToCopy.isNotEmpty()) {
                    SyncForegroundService.startOrUpdate(appContext, "並列読込 & 2レーン共有P2P送信中...")
                }
                _uiState.update {
                    it.copy(
                        progressPhase = "transferring",
                        phase = "転送中 (${filesToCopy.size}件)",
                        totalFilesToCopy = filesToCopy.size,
                        candidateFiles = plan.candidateFiles,
                        completedFiles = 0,
                        skippedFiles = plan.unchangedCount,
                        failedFiles = 0,
                        hashMismatchRetryCount = 0,
                        totalBytesToCopy = plan.bytesToTransfer,
                        transferredBytes = 0L
                    )
                }
                emitPhaseUpdate("transferring", "送信中 (${filesToCopy.size}件)")

                if (filesToCopy.isEmpty()) {
                    finalizeSenderTransferAfterVerify()
                } else {
                    txPipeline?.startSending(transferId, filesToCopy)
                }
            } catch (t: Throwable) {
                SyncForegroundService.stop(appContext)
                _uiState.update {
                    it.copy(
                        isBusy = false,
                        localActivePaths = emptyList(),
                        progressPhase = "error",
                        phase = "転送開始エラー"
                    )
                }
                appendLog(LogLevel.ERROR, "sync", "転送開始エラー: ${t.message ?: t.javaClass.simpleName}")
            }
        }
    }

    fun cancelSync() {
        autoSyncSuppressed = true
        val tid = currentTransferId
        txPipeline?.cancel()
        rxPipeline?.reset("")
        stagingManager.cancelAndCleanup()
        SyncForegroundService.stop(appContext)
        sendControlJson(JSONObject().apply {
            put("type", "sync:cancel")
            put("transferId", tid)
            put("reason", "ユーザー操作により同期を中止しました")
        })
        finalizeTransferStats(System.currentTimeMillis())
        if (_uiState.value.role == DeviceRole.RECEIVER && receiverWrittenPaths.isNotEmpty()) {
            val snapshotFiles = localFilesByPath.values.sortedBy { it.relativePath }
            localFiles = snapshotFiles
            val totalBytes = snapshotFiles.sumOf { it.size }
            localTotalBytes.set(totalBytes)
            val ver = localVersionGen.incrementAndGet()
            _uiState.update {
                it.copy(
                    isBusy = false,
                    autoSyncSuppressed = true,
                    localActivePaths = emptyList(),
                    scannedCount = snapshotFiles.size,
                    scannedTotalBytes = totalBytes,
                    localFilesVersion = ver,
                    localFolders = DiffAndTreeEngine.buildFolderSummaries(snapshotFiles),
                    progressPhase = "idle",
                    phase = "中止"
                )
            }
        } else {
            _uiState.update {
                it.copy(
                    isBusy = false,
                    autoSyncSuppressed = true,
                    localActivePaths = emptyList(),
                    progressPhase = "idle",
                    phase = "中止"
                )
            }
        }
        emitPhaseUpdate("idle", "ユーザーにより中止")
        appendLog(LogLevel.WARN, "sync", "同期を中止しました")
    }

    private fun ensureDestIndexReady(): Boolean {
        val reqId = UUID.randomUUID().toString()
        val future = CompletableFuture<Unit>()
        destIndexWaiters[reqId] = future
        remoteFilesByPath.clear()
        remoteManifest.clear()
        sendControlJson(JSONObject().apply {
            put("type", "sync:request-dest-index")
            put("requestId", reqId)
        })
        return try {
            future.get(60, TimeUnit.SECONDS)
            true
        } catch (_: Throwable) {
            destIndexWaiters.remove(reqId)
            appendLog(LogLevel.ERROR, "scan", "受信先インデックスの取得がタイムアウトしました")
            false
        }
    }

    private fun finalizeSenderTransferAfterVerify() {
        try {
            val tid = currentTransferId
            val plan = activePlan
            val copyItems = plan?.items?.filter {
                it.status == DiffStatus.NEW || it.status == DiffStatus.UPDATED
            } ?: emptyList()

            var verifiedCount = 0
            var failedCount = 0
            var failedPaths = emptyList<String>()
            if (copyItems.isNotEmpty()) {
                val reqId = UUID.randomUUID().toString()
                val itemsArr = JSONArray()
                for (it in copyItems) {
                    itemsArr.put(JSONObject().apply {
                        put("relativePath", it.relativePath)
                        put("expectedSize", it.sourceSize)
                        put("expectedHash", computedSourceHashes[it.relativePath] ?: "")
                        put("sourceLastModified", it.sourceLastModified)
                    })
                }
                val verifyFuture = CompletableFuture<Triple<List<String>, Int, List<String>>>()
                verifyWaiters[reqId] = verifyFuture
                _uiState.update {
                    it.copy(
                        progressPhase = "verifying",
                        phase = "書込後 SHA-256 検証確認中..."
                    )
                }
                emitPhaseUpdate("verifying", "書込後 SHA-256 検証確認中...")
                sendControlJson(JSONObject().apply {
                    put("type", "sync:verify-written")
                    put("transferId", tid)
                    put("requestId", reqId)
                    put("items", itemsArr)
                })
                lastVerifyProgressAtMs = System.currentTimeMillis()
                try {
                    var res: Triple<List<String>, Int, List<String>>? = null
                    while (res == null) {
                        try {
                            res = verifyFuture.get(15, TimeUnit.SECONDS)
                        } catch (_: java.util.concurrent.TimeoutException) {
                            val idleSinceProgress = System.currentTimeMillis() - lastVerifyProgressAtMs
                            if (idleSinceProgress >= 180_000L) {
                                throw java.util.concurrent.TimeoutException("Verify progress stalled for ${idleSinceProgress / 1000L}s")
                            }
                        }
                    }
                    verifiedCount = res.first.size
                    failedCount = res.second
                    failedPaths = res.third
                } catch (_: Throwable) {
                    verifyWaiters.remove(reqId)
                    failedCount = copyItems.size
                    failedPaths = copyItems.map { it.relativePath }
                }
            }

            val unchangedManifest = JSONArray()
            if (plan != null) {
                val now = System.currentTimeMillis()
                for (it in plan.items) {
                    if (it.status == DiffStatus.UNCHANGED) {
                        unchangedManifest.put(
                            ManifestEntry(
                                relativePath = it.relativePath,
                                sourceSize = it.sourceSize,
                                sourceLastModified = it.sourceLastModified,
                                sourceHash = it.sourceHash,
                                destSize = it.destSize ?: it.sourceSize,
                                destLastModifiedAtBackup = it.sourceLastModified,
                                backedUpAt = now
                            ).toJson()
                        )
                    }
                }
            }

            val retryCount = txPipeline?.getHashMismatchRetryCount() ?: _uiState.value.hashMismatchRetryCount
            val candidateCount = plan?.candidateFiles ?: plan?.totalSourceFiles ?: _uiState.value.scannedCount
            val summaryMeta = JSONObject().apply {
                put("totalSourceFiles", candidateCount)
                put("candidateFiles", candidateCount)
                put("totalSourceBytes", plan?.totalSourceBytes ?: _uiState.value.scannedTotalBytes)
                put("newCount", plan?.newCount ?: 0)
                put("updatedCount", plan?.updatedCount ?: 0)
                put("unchangedCount", plan?.unchangedCount ?: 0)
                put("transferFileCount", plan?.transferFileCount ?: copyItems.size)
                put("bytesToTransfer", plan?.bytesToTransfer ?: _uiState.value.totalBytesToCopy)
                put("bytesSaved", plan?.bytesSaved ?: 0L)
                put("hashMismatchRetryCount", retryCount)
                put("verifiedFiles", verifiedCount)
                put("reCopiedFiles", retryCount)
                put("verificationFailedFiles", failedCount)
                put("reCopyRequiredPaths", JSONArray(failedPaths))
            }

            sendControlJson(JSONObject().apply {
                put("type", "sync:complete")
                put("transferId", tid)
                put("unchangedManifestUpdates", unchangedManifest)
                put("summaryMeta", summaryMeta)
            })

            SyncForegroundService.stop(appContext)
            val completedAt = System.currentTimeMillis()
            finalizeTransferStats(completedAt)
            val state = _uiState.value
            val startedAt = transferStartedAt.takeIf { it > 0L } ?: completedAt
            val record = SyncRecord(
                id = tid.ifEmpty { UUID.randomUUID().toString() },
                role = DeviceRole.SENDER,
                folderName = state.folderName,
                peerName = state.partnerPeer?.deviceName ?: "相手端末",
                startedAt = startedAt,
                completedAt = completedAt,
                totalFilesScanned = candidateCount,
                candidateFiles = candidateCount,
                copiedFiles = verifiedCount,
                skippedFiles = plan?.unchangedCount ?: 0,
                deletedFiles = plan?.deletedCount ?: 0,
                hashMismatchRetryCount = retryCount,
                bytesTransferred = state.transferredBytes,
                bytesSaved = plan?.bytesSaved ?: 0L,
                status = if (failedCount == 0) "completed" else "error",
                errorMessage = if (failedCount > 0) "${failedCount}件のSHA検証不一致" else null
            )
            appendSyncHistory(record)
            _uiState.update {
                it.copy(
                    isBusy = false,
                    localActivePaths = emptyList(),
                    candidateFiles = candidateCount,
                    completedFiles = verifiedCount,
                    failedFiles = failedCount,
                    hashMismatchRetryCount = retryCount,
                    progressPhase = if (failedCount == 0) "completed" else "error",
                    phase = if (failedCount == 0) "完了" else "一部再コピーが必要 ($failedCount 件)",
                    copyResult = CopyResultSummary(
                        id = record.id,
                        role = DeviceRole.SENDER,
                        status = if (failedCount == 0) "completed" else "partial_error",
                        folderName = state.folderName,
                        peerName = state.partnerPeer?.deviceName ?: "相手端末",
                        startedAt = startedAt,
                        completedAt = completedAt,
                        durationMs = (completedAt - startedAt).coerceAtLeast(0L),
                        totalFilesScanned = candidateCount,
                        candidateFiles = candidateCount,
                        totalSourceBytes = plan?.totalSourceBytes ?: state.scannedTotalBytes,
                        totalFilesToCopy = plan?.transferFileCount ?: copyItems.size,
                        newCount = plan?.newCount ?: 0,
                        updatedCount = plan?.updatedCount ?: 0,
                        bytesToTransfer = plan?.bytesToTransfer ?: state.totalBytesToCopy,
                        copiedFiles = verifiedCount,
                        skippedFiles = record.skippedFiles,
                        duplicateSkippedFiles = 0,
                        deletedFiles = record.deletedFiles,
                        failedFiles = failedCount,
                        hashMismatchRetryCount = retryCount,
                        bytesTransferred = state.transferredBytes,
                        bytesSaved = record.bytesSaved,
                        verifiedFiles = verifiedCount,
                        reCopiedFiles = retryCount,
                        verificationFailedFiles = failedCount,
                        reCopyRequiredPaths = failedPaths,
                        errorMessage = record.errorMessage
                    )
                )
            }
            emitPhaseUpdate(if (failedCount == 0) "completed" else "error", "同期完了")
        } catch (t: Throwable) {
            SyncForegroundService.stop(appContext)
            _uiState.update {
                it.copy(
                    isBusy = false,
                    localActivePaths = emptyList(),
                    progressPhase = "error",
                    phase = "完了処理エラー"
                )
            }
            appendLog(LogLevel.ERROR, "sync", "完了処理エラー: ${t.message ?: t.javaClass.simpleName}")
        }
    }

    private fun appendSyncHistory(record: SyncRecord) {
        val next = (listOf(record) + _uiState.value.syncHistory).take(100)
        persistence.saveHistory(next)
        _uiState.update { it.copy(syncHistory = next) }
    }

    private fun maybeTriggerAutoTransfer() {
        val state = _uiState.value
        if (autoSyncSuppressed || state.role != DeviceRole.SENDER) return
        val partner = state.partnerPeer ?: return
        if (partner.role != DeviceRole.RECEIVER) return
        if (!state.scanDone || state.isScanning || !partner.ready) return
        if (state.folderName.isEmpty() || partner.folderName.isNullOrEmpty()) return
        if (state.isBusy || state.sessionId == null) return

        val key = "${state.sessionId}::${state.folderName}::${state.scannedCount}::${partner.folderName}"
        if (lastAutoSyncKey == key) return
        lastAutoSyncKey = key
        appendLog(
            LogLevel.INFO,
            "sync",
            "双方のスキャン完了を確認 — 「${state.folderName}」→「${partner.folderName}」で自動転送を開始します"
        )
        startSync(scopeOverride = null, manual = false)
    }

    private fun emitPhaseUpdate(phaseWire: String, detail: String?) {
        val state = _uiState.value
        if (state.sessionId == null) return
        val now = System.currentTimeMillis()
        if (phaseWire == "transferring" && now - lastPhaseBroadcastAt < 350L) return
        lastPhaseBroadcastAt = now
        sendControlJson(JSONObject().apply {
            put("type", "sync:phase")
            put("phase", phaseWire)
            if (!detail.isNullOrEmpty()) put("detail", detail)
            put("updatedAt", now)
            put("activePaths", JSONArray(state.localActivePaths))
        })
    }

    private fun emitSenderTelemetry(force: Boolean) {
        val state = _uiState.value
        if (state.sessionId == null || state.role != DeviceRole.SENDER) return
        val now = System.currentTimeMillis()
        if (!force && now - lastTelemetrySentAt < 350L) return
        lastTelemetrySentAt = now

        val snaps = laneManager.getSnapshots()
        val laneArr = JSONArray()
        var transportQueued = 0L
        var laneBpsSum = 0L
        var activeConns = 0
        for (i in 0 until DataLaneManager.LANE_COUNT) {
            val l = snaps.find { it.laneIndex == i }
            val open = l?.open == true
            val q = l?.queueBytes ?: 0L
            val cap = l?.capacityBytes ?: DataLaneManager.HIGH_WATER_PER_LANE
            val bps = if (state.writePaused) 0L else (l?.bytesPerSec ?: 0L)
            if (open) activeConns++
            transportQueued += q
            laneBpsSum += bps
            laneArr.put(JSONObject().apply {
                put("lane", i)
                put("open", open)
                put("queuedBytes", q)
                put("bufferedAmount", 0L)
                put("capacityBytes", cap)
                put("bytesPerSec", bps)
                put("totalSentBytes", l?.totalSentBytes ?: 0L)
                put("congested", l?.congested == true)
            })
        }

        val metricsObj = JSONObject().apply {
            put("transportMode", if (state.transportMode == PeerTransport.RELAY) "ws" else "p2p")
            put("activeConnections", activeConns.coerceAtLeast(1))
            put("targetConnections", DataLaneManager.LANE_COUNT)
            put("readBufferCapacityBytes", SenderReadPipeline.MAX_QUEUED_READ_BYTES)
            put("readBufferUsedBytes", state.readQueueBytes)
            put("readBytesPerSec", state.readSpeedBps)
            put("transportBufferCapacityBytes", DataLaneManager.LANE_COUNT * DataLaneManager.HIGH_WATER_PER_LANE)
            put("transportBufferUsedBytes", transportQueued)
            put("transportBytesPerSec", if (state.writePaused) 0L else if (laneBpsSum > 0L) laneBpsSum else state.speedBps)
            put("lanes", laneArr)
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:telemetry")
            put("transferId", currentTransferId)
            put("metrics", metricsObj)
        })
    }

    private fun handleControlJson(raw: String, fromP2p: Boolean, p2pConnId: String?) {
        try {
            handleControlJsonInternal(raw, fromP2p, p2pConnId)
        } catch (t: Throwable) {
            appendLog(
                LogLevel.ERROR,
                if (fromP2p) "p2p" else "ws",
                "制御メッセージ処理エラーを回避しました: ${t.javaClass.simpleName}: ${t.message ?: "unknown"}"
            )
        }
    }

    private fun handleControlJsonInternal(raw: String, fromP2p: Boolean, p2pConnId: String?) {
        val obj = try { JSONObject(raw) } catch (_: Throwable) { return }
        when (obj.optString("type")) {
            "p2p:hello" -> {
                if (!fromP2p || p2pConnId == null) return
                val peerObj = obj.optJSONObject("peer") ?: return
                val sender = PeerInfo.fromJson(peerObj, PeerTransport.P2P_LAN)
                val pairMode = obj.optString("pairMode", "manual")
                val state = _uiState.value

                if (state.sessionId != null || (activeControlTransport == ActiveControlTransport.P2P_HOST && activeP2pHostConnId != p2pConnId)) {
                    p2pNode.sendHostControlJson(
                        p2pConnId,
                        JSONObject().apply {
                            put("type", "pair:rejected")
                            put("reason", "相手端末は別のセッションに接続中です")
                        }
                    )
                    p2pNode.closeHostControlConnection(p2pConnId)
                    return
                }

                // Resolve simultaneous outgoing P2P_CLIENT collision deterministically by deviceId
                if (activeControlTransport == ActiveControlTransport.P2P_CLIENT && state.sessionId == null) {
                    val senderDevId = sender.deviceId
                    if (senderDevId != null && senderDevId.isNotEmpty() && deviceId < senderDevId) {
                        p2pNode.sendHostControlJson(
                            p2pConnId,
                            JSONObject().apply {
                                put("type", if (pairMode == "auto") "pair:auto-connect-declined" else "pair:rejected")
                                put("reason", "同時接続の競合を回避しました（相手側からの接続を待機）")
                            }
                        )
                        p2pNode.closeHostControlConnection(p2pConnId)
                        return
                    }
                }

                if (pairMode == "auto") {
                    val selfName = state.deviceName.trim()
                    val expectedPartner = obj.optString("expectedPartnerName", "").trim()
                    val senderName = sender.deviceName.trim()
                    val approved = state.autoCoupleEnabled &&
                        selfName == expectedPartner &&
                        !suppressedAutoPairDevices.contains(selfName) &&
                        !suppressedAutoPairDevices.contains(senderName) &&
                        state.coupledDevices.any {
                            it.selfDeviceName == selfName && it.partnerDeviceName == senderName
                        }
                    if (approved) {
                        acceptP2pHostSession(p2pConnId, sender)
                    } else {
                        p2pNode.sendHostControlJson(
                            p2pConnId,
                            JSONObject().apply {
                                put("type", "pair:auto-connect-declined")
                                put("reason", "カップリング自動接続条件を満たしていません")
                            }
                        )
                        p2pNode.closeHostControlConnection(p2pConnId)
                    }
                    return
                }

                pendingP2pRequests[p2pConnId] = sender
                _uiState.update {
                    it.copy(
                        incomingRequestId = "p2p:$p2pConnId",
                        incomingFromPeer = sender
                    )
                }
                p2pNode.sendHostControlJson(
                    p2pConnId,
                    JSONObject().apply {
                        put("type", "pair:outgoing-ack")
                        put(
                            "targetPeer",
                            buildSelfPeerInfo(
                                PeerTransport.P2P_LAN,
                                p2pNode.getLocalIpv4Address(),
                                p2pNode.listeningPort
                            ).toJson()
                        )
                    }
                )
            }

            "discovery:peers" -> {
                if (!_uiState.value.relayEnabled) return
                val arr = obj.optJSONArray("peers") ?: JSONArray()
                val list = ArrayList<PeerInfo>(arr.length())
                for (i in 0 until arr.length()) {
                    val item = arr.optJSONObject(i) ?: continue
                    list.add(PeerInfo.fromJson(item, PeerTransport.RELAY))
                }
                relayPeersCache = list
                rebuildDiscoveredPeers()
            }

            "pair:incoming" -> {
                val reqId = obj.optString("requestId")
                val fromObj = obj.optJSONObject("fromPeer") ?: return
                val from = PeerInfo.fromJson(fromObj, PeerTransport.RELAY)
                _uiState.update { it.copy(incomingRequestId = reqId, incomingFromPeer = from) }
            }

            "pair:auto-verify" -> {
                val reqId = obj.optString("requestId")
                val expectedSelf = obj.optString("expectedSelfName").trim()
                val expectedPartner = obj.optString("expectedPartnerName").trim()
                val state = _uiState.value
                val approved = state.autoCoupleEnabled &&
                    state.deviceName.trim() == expectedSelf &&
                    !suppressedAutoPairDevices.contains(expectedPartner) &&
                    state.coupledDevices.any {
                        it.selfDeviceName == expectedSelf && it.partnerDeviceName == expectedPartner
                    }
                controlWs?.send(JSONObject().apply {
                    put("type", "pair:auto-verify-result")
                    put("requestId", reqId)
                    put("approved", approved)
                }.toString())
            }

            "pair:rejected" -> {
                val reason = obj.optString("reason", "接続が拒否されました")
                if (fromP2p && activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                    val wsToClose: WebSocket?
                    synchronized(p2pSessionLock) {
                        wsToClose = p2pControlWs
                        p2pControlWs = null
                        activeP2pTargetHost = null
                        activeP2pTargetPort = null
                        activeControlTransport = ActiveControlTransport.NONE
                    }
                    try {
                        wsToClose?.close(1000, "rejected")
                    } catch (_: Throwable) {
                    }
                }
                _uiState.update {
                    it.copy(
                        outgoingRequestId = null,
                        outgoingTargetPeer = null,
                        outgoingTargetName = null,
                        pairError = reason
                    )
                }
                appendLog(LogLevel.WARN, "ws", reason)
            }

            "pair:outgoing-ack" -> {
                val target = obj.optJSONObject("targetPeer")?.let {
                    PeerInfo.fromJson(it, if (fromP2p) PeerTransport.P2P_LAN else PeerTransport.RELAY)
                }
                val reqId = obj.optString("requestId", "").takeIf { it.isNotEmpty() }
                if (target != null) {
                    _uiState.update {
                        it.copy(
                            outgoingRequestId = reqId ?: it.outgoingRequestId ?: UUID.randomUUID().toString(),
                            outgoingTargetPeer = target,
                            outgoingTargetName = target.deviceName
                        )
                    }
                }
            }

            "pair:cancel-request", "pair:request-cancelled" -> {
                if (fromP2p && p2pConnId != null) {
                    pendingP2pRequests.remove(p2pConnId)
                    p2pNode.closeHostControlConnection(p2pConnId)
                }
                _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
            }

            "pair:auto-connect-declined" -> {
                val reason = obj.optString("reason", "")
                if (fromP2p && activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                    val wsToClose: WebSocket?
                    synchronized(p2pSessionLock) {
                        wsToClose = p2pControlWs
                        p2pControlWs = null
                        activeP2pTargetHost = null
                        activeP2pTargetPort = null
                        activeControlTransport = ActiveControlTransport.NONE
                    }
                    try {
                        wsToClose?.close(1000, "declined")
                    } catch (_: Throwable) {
                    }
                }
                if (reason.isNotEmpty()) {
                    appendLog(LogLevel.WARN, "pair", reason)
                }
            }

            "pair:partner-reconnecting" -> {
                val name = obj.optString("deviceName", "相手端末")
                appendLog(LogLevel.WARN, "ws", "$name が再接続中（猶予ウィンドウ内）...")
            }

            "pair:state" -> {
                val sessionId = obj.optString("sessionId")
                if (sessionId.isEmpty()) return
                val selfId = obj.optString("selfId")
                val previousSessionId = _uiState.value.sessionId
                if (fromP2p && activeControlTransport == ActiveControlTransport.P2P_HOST && previousSessionId != null) {
                    // Ignore stray client pair:state while already serving as active P2P host
                    return
                }
                val transport = if (fromP2p) PeerTransport.P2P_LAN else PeerTransport.RELAY
                if (!fromP2p) {
                    activeControlTransport = ActiveControlTransport.RELAY
                }
                val arr = obj.optJSONArray("peers") ?: JSONArray()
                var partner: PeerInfo? = null
                var selfPeer: PeerInfo? = null
                for (i in 0 until arr.length()) {
                    val pObj = arr.optJSONObject(i) ?: continue
                    val p = PeerInfo.fromJson(pObj, transport)
                    if (p.id == selfId) selfPeer = p else partner = p
                }
                val roleChanged = selfPeer != null && selfPeer.role != _uiState.value.role
                if (roleChanged && selfPeer != null) {
                    persistence.saveRole(selfPeer.role)
                }
                if (partner != null) {
                    recordCoupledDevice(partner.deviceName)
                }
                _uiState.update {
                    it.copy(
                        sessionId = sessionId,
                        partnerPeer = partner,
                        transportMode = transport,
                        role = selfPeer?.role ?: it.role,
                        remoteFolderName = partner?.folderName ?: "",
                        outgoingRequestId = null,
                        outgoingTargetPeer = null,
                        outgoingTargetName = null,
                        pairError = null
                    )
                }
                p2pNode.updateSelfState(buildSelfBeaconState())
                if (sessionId != previousSessionId || laneManager.openLaneCount() == 0) {
                    val laneBase = if (fromP2p) {
                        val h = activeP2pTargetHost ?: partner?.host
                        val pt = activeP2pTargetPort ?: partner?.port
                        if (isValidWsHostPort(h, pt)) "ws://${h!!.trim()}:$pt" else ""
                    } else {
                        toWsBase(_uiState.value.serverUrl)
                    }
                    if (laneBase.startsWith("ws://") || laneBase.startsWith("wss://")) {
                        laneManager.connect(laneBase, sessionId, deviceId)
                    } else {
                        appendLog(LogLevel.WARN, if (fromP2p) "p2p" else "ws", "データレーン接続先が未確定のためスキップしました ($laneBase)")
                    }
                    appendLog(
                        LogLevel.SUCCESS,
                        if (fromP2p) "p2p" else "ws",
                        "ペアリング確立 [${transport.labelJa}] (2並列共有レーン起動): ${partner?.deviceName ?: ""}"
                    )
                    sendLocalTree()
                    sendAvailableFolders()
                }
                maybeTriggerAutoTransfer()
            }

            "peer:update" -> {
                if (!fromP2p) return
                val existing = _uiState.value.partnerPeer ?: return
                val nextRole = DeviceRole.fromWire(obj.optString("role", existing.role.wireValue))
                val nextName = obj.optString("deviceName", existing.deviceName)
                val nextFolder = obj.optString("folderName", "").takeIf { it.isNotEmpty() } ?: existing.folderName
                val nextReady = obj.optBoolean("ready", existing.ready)
                val nextCount = if (obj.has("fileCount")) obj.optInt("fileCount") else existing.fileCount
                val nextBytes = if (obj.has("totalBytes")) obj.optLong("totalBytes") else existing.totalBytes
                val updatedPartner = existing.copy(
                    role = nextRole,
                    deviceName = nextName,
                    folderName = nextFolder,
                    ready = nextReady,
                    fileCount = nextCount,
                    totalBytes = nextBytes
                )
                // Only flip self when the partner explicitly requested a role swap (prevents ping-pong loops)
                val shouldFlipSelf = obj.optBoolean("roleSwap", false) && nextRole == _uiState.value.role
                val nextSelfRole = if (shouldFlipSelf) nextRole.toggled() else _uiState.value.role
                if (shouldFlipSelf) {
                    persistence.saveRole(nextSelfRole)
                }
                _uiState.update {
                    it.copy(
                        role = nextSelfRole,
                        partnerPeer = updatedPartner,
                        remoteFolderName = updatedPartner.folderName ?: it.remoteFolderName
                    )
                }
                if (shouldFlipSelf) {
                    p2pNode.updateSelfState(buildSelfBeaconState())
                    sendPeerUpdate(forcePartnerFlip = false)
                }
                maybeTriggerAutoTransfer()
            }

            "pair:left" -> {
                if (fromP2p) {
                    if (activeControlTransport == ActiveControlTransport.P2P_CLIENT) {
                        p2pControlWs?.close(1000, "left")
                        p2pControlWs = null
                    } else if (activeControlTransport == ActiveControlTransport.P2P_HOST) {
                        p2pNode.closeHostControlConnection(activeP2pHostConnId)
                        activeP2pHostConnId = null
                    }
                    activeControlTransport = ActiveControlTransport.NONE
                }
                clearSessionState("切断")
            }

            "sync:phase" -> {
                lastReceiverHeartbeatAtMs = System.currentTimeMillis()
                val phaseInfo = PeerPhaseInfo.fromJson(obj)
                _uiState.update {
                    it.copy(
                        remotePhase = phaseInfo,
                        remoteActivePaths = if (phaseInfo.activePaths.isNotEmpty()) phaseInfo.activePaths else it.remoteActivePaths
                    )
                }
            }

            "sync:active-paths" -> {
                val arr = obj.optJSONArray("activePaths") ?: JSONArray()
                val list = List(arr.length()) { idx -> arr.optString(idx) }.filter { it.isNotEmpty() }
                _uiState.update { it.copy(remoteActivePaths = list) }
            }

            "sync:scan-complete" -> {
                val fName = obj.optString("folderName", "")
                val fCount = obj.optInt("fileCount", 0)
                if (fromP2p && fName.isNotEmpty()) {
                    _uiState.update { state ->
                        val updatedPartner = state.partnerPeer?.copy(
                            folderName = fName,
                            ready = true,
                            fileCount = fCount
                        )
                        state.copy(partnerPeer = updatedPartner, remoteFolderName = fName)
                    }
                }
                appendLog(LogLevel.INFO, "scan", "相手端末のスキャン完了を受信: $fName (${fCount}件)")
                maybeTriggerAutoTransfer()
            }

            "sync:request-tree" -> {
                sendLocalTree()
                sendAvailableFolders()
            }

            "sync:available-folders" -> {
                val arr = obj.optJSONArray("folders") ?: JSONArray()
                val seen = LinkedHashSet<String>()
                for (i in 0 until arr.length()) {
                    val name = arr.optString(i, "").trim()
                    if (name.isNotEmpty()) seen.add(name)
                }
                _uiState.update { it.copy(remoteSavedFolders = seen.toList()) }
            }

            "sync:request-switch-folder" -> {
                val reqId = obj.optString("requestId", "")
                val targetName = obj.optString("folderName", "").trim()
                val cur = _uiState.value
                if (targetName.isEmpty()) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("folderName", targetName)
                        put("error", "フォルダ名が空です")
                    })
                    return
                }
                if (cur.isBusy) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("folderName", targetName)
                        put("error", "相手端末が転送中のためフォルダを切り替えられません")
                    })
                    return
                }
                if (cur.folderName.equals(targetName, ignoreCase = true) && cur.scanDone && !cur.isScanning) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", true)
                        put("folderName", cur.folderName)
                        put("alreadyActive", true)
                    })
                    sendPeerUpdate()
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:scan-complete")
                        put("role", cur.role.wireValue)
                        put("folderName", cur.folderName)
                        put("fileCount", localFiles.size)
                        put("totalBytes", cur.scannedTotalBytes)
                    })
                    sendLocalTree()
                    return
                }
                val match = cur.savedProfiles.firstOrNull {
                    it.role == cur.role && it.folderName.equals(targetName, ignoreCase = true)
                } ?: cur.savedProfiles.firstOrNull {
                    it.folderName.equals(targetName, ignoreCase = true)
                }
                if (match == null) {
                    val msg = "対象フォルダが受信側に見つかりません: $targetName"
                    appendLog(LogLevel.WARN, "scan", msg)
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("folderName", targetName)
                        put("error", msg)
                    })
                    return
                }
                val hasPerm = cur.hasAllFilesAccess ||
                    cachedPersistedWriteUris.contains(match.treeUriString) ||
                    cachedPersistedReadUris.contains(match.treeUriString) ||
                    try {
                        appContext.contentResolver.persistedUriPermissions.any {
                            it.uri.toString() == match.treeUriString && (it.isReadPermission || it.isWritePermission)
                        }
                    } catch (_: Throwable) { false }
                if (!hasPerm) {
                    val msg = "受信側フォルダのアクセス許可がありません: ${match.folderName}"
                    appendLog(LogLevel.WARN, "scan", msg)
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("folderName", match.folderName)
                        put("error", msg)
                    })
                    return
                }
                try {
                    val uri = Uri.parse(match.treeUriString)
                    appendLog(LogLevel.INFO, "scan", "相手端末からの要求でフォルダ切替: ${match.folderName}")
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", true)
                        put("folderName", match.folderName)
                    })
                    selectFolderUri(uri, existingProfileId = match.id)
                } catch (t: Throwable) {
                    val msg = "フォルダ切替失敗 (${match.folderName}): ${t.message}"
                    appendLog(LogLevel.ERROR, "scan", msg)
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:switch-folder-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("folderName", match.folderName)
                        put("error", msg)
                    })
                }
            }

            "sync:switch-folder-ack" -> {
                val ok = obj.optBoolean("ok", false)
                val targetName = obj.optString("folderName", "")
                val err = obj.optString("error", "")
                if (!ok) {
                    val msg = if (err.isNotEmpty()) err else "受信側フォルダ切替に失敗しました: $targetName"
                    appendLog(LogLevel.WARN, "sync", msg)
                    _uiState.update { it.copy(folderError = msg) }
                } else {
                    appendLog(LogLevel.INFO, "sync", "受信側フォルダ切替受付: $targetName")
                }
            }

            "sync:create-dir" -> {
                val reqId = obj.optString("requestId", "")
                val parentPath = obj.optString("parentPath", "").trim('/')
                val folderName = obj.optString("name", "").trim()
                val engine = safEngine
                if (engine == null) {
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:create-dir-ack")
                        put("requestId", reqId)
                        put("ok", false)
                        put("error", "相手端末でフォルダが開かれていません")
                    })
                    return
                }
                scope.launch(Dispatchers.IO) {
                    try {
                        val createdRel = engine.createSubDirectory(parentPath, folderName)
                        localEmptyDirSet.add(createdRel)
                        val ver = localVersionGen.incrementAndGet()
                        _uiState.update {
                            it.copy(
                                localFilesVersion = ver,
                                localEmptyDirs = localEmptyDirSet.sorted()
                            )
                        }
                        appendLog(LogLevel.SUCCESS, "sync", "相手端末からの要求でフォルダを作成しました: $createdRel")
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:create-dir-ack")
                            put("requestId", reqId)
                            put("ok", true)
                            put("createdPath", createdRel)
                        })
                        sendLocalTree()
                    } catch (t: Throwable) {
                        val err = t.message ?: t.javaClass.simpleName
                        appendLog(LogLevel.WARN, "sync", "新規フォルダ作成失敗 ($folderName): $err")
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:create-dir-ack")
                            put("requestId", reqId)
                            put("ok", false)
                            put("error", err)
                        })
                    }
                }
            }

            "sync:create-dir-ack" -> {
                val ok = obj.optBoolean("ok", false)
                val createdPath = obj.optString("createdPath", "").trim('/')
                val err = obj.optString("error", "")
                if (ok && createdPath.isNotEmpty()) {
                    remoteEmptyDirSet.add(createdPath)
                    val rVer = remoteVersionGen.incrementAndGet()
                    _uiState.update {
                        it.copy(
                            remoteFilesVersion = rVer,
                            remoteEmptyDirs = remoteEmptyDirSet.sorted(),
                            folderError = null
                        )
                    }
                    appendLog(LogLevel.SUCCESS, "sync", "相手端末に新規フォルダを作成しました: $createdPath")
                } else if (!ok) {
                    val msg = if (err.isNotEmpty()) err else "相手端末での新規フォルダ作成に失敗しました"
                    appendLog(LogLevel.WARN, "sync", msg)
                    _uiState.update { it.copy(folderError = msg) }
                }
            }

            "sync:list-storage-roots" -> {
                val requestId = obj.optString("requestId", "")
                scope.launch {
                    try {
                        val hasAll = StorageSafEngine.hasAllFilesAccess(appContext)
                        val roots = StorageVolumeBrowser.listMountedRoots(appContext)
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:list-storage-roots-ack")
                            put("requestId", requestId)
                            put("ok", true)
                            put("hasAllFilesAccess", hasAll)
                            put("roots", JSONArray().apply {
                                for (r in roots) put(r.toJson())
                            })
                        })
                    } catch (t: Throwable) {
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:list-storage-roots-ack")
                            put("requestId", requestId)
                            put("ok", false)
                            put("error", t.message ?: t.javaClass.simpleName)
                            put("roots", JSONArray())
                        })
                    }
                }
            }

            "sync:list-storage-roots-ack",
            "sync:list-storage-children-ack",
            "sync:create-storage-dir-ack" -> {
                try {
                    onRuleTreeEvent?.invoke(obj.toString())
                } catch (_: Throwable) {
                }
            }

            "sync:list-storage-children" -> {
                val requestId = obj.optString("requestId", "")
                val rootId = obj.optString("rootId", "primary")
                val relPath = obj.optString("relativePath", "")
                scope.launch {
                    try {
                        val folders = StorageVolumeBrowser.listChildFolders(appContext, rootId, relPath)
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:list-storage-children-ack")
                            put("requestId", requestId)
                            put("ok", true)
                            put("rootId", rootId)
                            put("relativePath", relPath)
                            put("folders", JSONArray().apply {
                                for (f in folders) put(f.toJson())
                            })
                        })
                    } catch (t: Throwable) {
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:list-storage-children-ack")
                            put("requestId", requestId)
                            put("ok", false)
                            put("rootId", rootId)
                            put("relativePath", relPath)
                            put("error", t.message ?: t.javaClass.simpleName)
                            put("folders", JSONArray())
                        })
                    }
                }
            }

            "sync:create-storage-dir" -> {
                val requestId = obj.optString("requestId", "")
                val rootId = obj.optString("rootId", "primary")
                val parentPath = obj.optString("parentPath", "")
                val name = obj.optString("name", "")
                scope.launch {
                    try {
                        val createdRel = StorageVolumeBrowser.createFolder(appContext, rootId, parentPath, name)
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:create-storage-dir-ack")
                            put("requestId", requestId)
                            put("ok", true)
                            put("rootId", rootId)
                            put("relativePath", createdRel)
                        })
                    } catch (t: Throwable) {
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:create-storage-dir-ack")
                            put("requestId", requestId)
                            put("ok", false)
                            put("rootId", rootId)
                            put("error", t.message ?: t.javaClass.simpleName)
                        })
                    }
                }
            }

            "sync:switch-storage-root" -> {
                val rootId = obj.optString("rootId", "primary")
                val relPath = obj.optString("relativePath", "")
                openLocalStorageRootPath(rootId, relPath)
            }

            "sync:tree" -> {
                val fName = obj.optString("folderName", "")
                val arr = obj.optJSONArray("files") ?: JSONArray()
                val list = ArrayList<FileEntryMeta>(arr.length())
                for (i in 0 until arr.length()) {
                    val o = arr.optJSONObject(i) ?: continue
                    list.add(FileEntryMeta(o.optString("relativePath"), o.optLong("size"), o.optLong("lastModified")))
                }
                list.sortBy { it.relativePath }
                val emptyArr = obj.optJSONArray("emptyDirs")
                if (emptyArr != null) {
                    remoteEmptyDirSet.clear()
                    for (i in 0 until emptyArr.length()) {
                        val d = emptyArr.optString(i, "").trim('/')
                        if (d.isNotEmpty()) remoteEmptyDirSet.add(d)
                    }
                } else if (!fName.equals(_uiState.value.remoteFolderName, ignoreCase = true)) {
                    remoteEmptyDirSet.clear()
                }
                remoteFilesList = list
                val rVer = remoteVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        remoteFolderName = fName,
                        remoteFilesVersion = rVer,
                        remoteEmptyDirs = remoteEmptyDirSet.sorted(),
                        remoteFolders = DiffAndTreeEngine.buildFolderSummaries(list)
                    )
                }
            }

            "sync:trigger-diff" -> {
                if (_uiState.value.role == DeviceRole.SENDER) {
                    val triggerScope = parseSyncScope(obj.optJSONObject("scope")?.toString())
                    previewDiff(triggerScope)
                }
            }

            "sync:trigger-copy" -> {
                if (_uiState.value.role == DeviceRole.SENDER) {
                    val triggerScope = parseSyncScope(obj.optJSONObject("scope")?.toString())
                    startSync(scopeOverride = triggerScope, manual = true)
                }
            }

            "sync:request-dest-index" -> {
                if (_uiState.value.role == DeviceRole.RECEIVER) {
                    sendDestIndex(obj.optString("requestId"))
                }
            }

            "sync:dest-manifest-fast" -> {
                val mObj = obj.optJSONObject("destManifest") ?: return
                val keys = mObj.keys()
                while (keys.hasNext()) {
                    val k = keys.next()
                    val entryObj = mObj.optJSONObject(k) ?: continue
                    remoteManifest[k] = ManifestEntry.fromJson(entryObj)
                }
            }

            "sync:dest-manifest-chunk" -> {
                val mObj = obj.optJSONObject("manifest") ?: return
                val keys = mObj.keys()
                while (keys.hasNext()) {
                    val k = keys.next()
                    val entryObj = mObj.optJSONObject(k) ?: continue
                    remoteManifest[k] = ManifestEntry.fromJson(entryObj)
                }
            }

            "sync:dest-index-chunk" -> {
                val arr = obj.optJSONArray("files") ?: return
                for (i in 0 until arr.length()) {
                    val f = arr.optJSONObject(i) ?: continue
                    val meta = FileEntryMeta(
                        relativePath = f.optString("relativePath"),
                        size = f.optLong("size"),
                        lastModified = f.optLong("lastModified"),
                        hash = f.optString("hash", "").takeIf { it.isNotEmpty() }
                    )
                    remoteFilesByPath[meta.relativePath] = meta
                }
            }

            "sync:dest-index-end" -> {
                val reqId = obj.optString("requestId")
                val list = remoteFilesByPath.values.sortedBy { it.relativePath }
                remoteFilesList = list
                val rVer = remoteVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        remoteFilesVersion = rVer,
                        remoteFolders = DiffAndTreeEngine.buildFolderSummaries(list)
                    )
                }
                destIndexWaiters.remove(reqId)?.complete(Unit)
            }

            "sync:request-dest-hashes" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val reqId = obj.optString("requestId")
                val arr = obj.optJSONArray("paths") ?: JSONArray()
                val engine = safEngine
                scope.launch {
                    val hashes = JSONObject()
                    val newlyHashed = ArrayList<HashCacheEntryInput>()
                    if (engine != null) {
                        for (i in 0 until arr.length()) {
                            val rel = arr.optString(i)
                            if (rel.isEmpty()) continue
                            try {
                                val existingMeta = localFilesByPath[rel]
                                val cached = existingMeta?.hash
                                val sha = if (!cached.isNullOrEmpty()) {
                                    cached
                                } else {
                                    val (sz, hex) = engine.computeSha256Direct(rel, directPool, existingMeta?.size ?: 256L * 1024L)
                                    val mtime = existingMeta?.lastModified ?: engine.getFileLastModified(rel)
                                    if (existingMeta != null) {
                                        localFilesByPath[rel] = existingMeta.copy(hash = hex)
                                    }
                                    if (hex.isNotEmpty()) {
                                        newlyHashed.add(
                                            HashCacheEntryInput(
                                                relativePath = rel,
                                                size = existingMeta?.size ?: sz,
                                                lastModified = mtime,
                                                sha256 = hex
                                            )
                                        )
                                    }
                                    hex
                                }
                                if (sha.isNotEmpty()) hashes.put(rel, sha)
                            } catch (_: Throwable) {
                            }
                        }
                    }
                    if (newlyHashed.isNotEmpty()) {
                        persistHashCacheEntriesAsync(
                            role = DeviceRole.RECEIVER,
                            rootFolder = activeTreeUri?.toString(),
                            rootFolderName = _uiState.value.folderName,
                            entries = newlyHashed
                        )
                    }
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:dest-hashes")
                        put("requestId", reqId)
                        put("hashes", hashes)
                    })
                }
            }

            "sync:dest-hashes" -> {
                val reqId = obj.optString("requestId")
                val hashesObj = obj.optJSONObject("hashes")
                val map = HashMap<String, String>()
                if (hashesObj != null) {
                    val keys = hashesObj.keys()
                    while (keys.hasNext()) {
                        val k = keys.next()
                        val v = hashesObj.optString(k, "")
                        if (v.isNotEmpty()) map[k] = v
                    }
                }
                destHashesWaiters.remove(reqId)?.complete(map)
            }

            "sync:start" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val tid = obj.optString("transferId")
                currentTransferId = tid
                transferStartedAt = System.currentTimeMillis()
                lastReceiverHeartbeatAtMs = transferStartedAt
                lastStallProbeSentAtMs = 0L
                lastStallWarnLogAtMs = 0L
                lastReceiverStallLogAtMs = 0L
                stallRecoveryRounds = 0
                resetTransferStats(transferStartedAt)
                remoteLaneSnapshots = emptyList()
                writeStartLogged = false
                pendingWritten.clear()
                receiverWrittenPaths.clear()
                receiverHashMismatchRetryCount.set(0)
                rxPipeline?.startTransfer(tid)
                val totalToCopy = obj.optInt("totalFilesToCopy", 0)
                val engine = safEngine
                val mode = _uiState.value.options.stagingMode
                val isExtSd = engine?.isExternalRemovableStorage() == true
                val wantStaging = totalToCopy > 0 && engine != null && when (mode) {
                    StagingMode.ALWAYS -> true
                    StagingMode.OFF -> false
                    StagingMode.AUTO -> isExtSd
                }
                activeTransferUsedStaging = if (wantStaging && engine != null) {
                    stagingManager.beginTransfer(tid, activeTreeUri?.toString() ?: "", engine)
                } else {
                    stagingManager.endStagingSessionForDirectMode()
                    false
                }
                if (totalToCopy > 0) {
                    SyncForegroundService.startOrUpdate(
                        appContext,
                        if (activeTransferUsedStaging) "内蔵メモリ高速受信 + 裏SD書込中" else "書込パイプライン稼働中"
                    )
                }
                val candidateCnt = if (obj.has("candidateFiles")) obj.optInt("candidateFiles", 0) else obj.optInt("totalFilesScanned", 0)
                val skipped = obj.optInt("skippedFiles", 0)
                val totalBytes = obj.optLong("totalBytesToCopy", 0L)
                appendLog(
                    LogLevel.INFO,
                    "sync",
                    "受信先で転送受信を開始しました: 候補 ${candidateCnt}件 / 実コピー予定 ${totalToCopy}件 / スキップ ${skipped}件 (${if (activeTransferUsedStaging) "2段ステージング" else "直接書込・完了後一括検証"})"
                )
                _uiState.update {
                    it.copy(
                        isBusy = true,
                        isExternalSdDest = isExtSd,
                        progressPhase = "transferring",
                        phase = if (activeTransferUsedStaging) "内蔵メモリへ高速受信中" else "受信中",
                        totalFilesToCopy = totalToCopy,
                        candidateFiles = candidateCnt,
                        completedFiles = 0,
                        skippedFiles = skipped,
                        failedFiles = 0,
                        hashMismatchRetryCount = 0,
                        totalBytesToCopy = totalBytes,
                        transferredBytes = 0L
                    )
                }
            }

            "sync:flow-control" -> {
                lastReceiverHeartbeatAtMs = System.currentTimeMillis()
                txPipeline?.setRemotePaused(obj.optBoolean("paused", false))
                val remoteWriteBps = if (obj.has("writeBytesPerSec")) obj.optLong("writeBytesPerSec", 0L) else null
                val remoteWriteUsed = if (obj.has("usedBytes")) obj.optLong("usedBytes", 0L) else null
                val remoteWriteCap = if (obj.has("capacityBytes")) obj.optLong("capacityBytes", 0L) else null
                _uiState.update {
                    it.copy(
                        writePaused = obj.optBoolean("paused", false),
                        writeSpeedBps = remoteWriteBps ?: it.writeSpeedBps,
                        bufferUsedBytes = remoteWriteUsed ?: it.bufferUsedBytes,
                        bufferCapacityBytes = remoteWriteCap?.takeIf { c -> c > 0L } ?: it.bufferCapacityBytes
                    )
                }
            }

            "sync:stall-probe" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val tid = obj.optString("transferId", currentTransferId)
                val pipeline = rxPipeline
                val unpaused = pipeline?.forceRefreshFlowControlAndTrim() == true
                val evicted = pipeline?.evictStalledIncomingFiles(15_000L) ?: emptyList()
                val snap = pipeline?.getStallSnapshot()
                if (snap != null) {
                    val bufMb = snap.bufferedBytes / (1024L * 1024L)
                    appendLog(
                        LogLevel.WARN,
                        "worker",
                        "受信側停止プローブ応答: buf=${bufMb}MB stage1=${snap.stage1Files} stage2=${snap.stage2Jobs} sha=${snap.inFlightSha} paused=${snap.paused} heap=${snap.heapPct}% idle=${snap.idleMs / 1000L}s unpaused=$unpaused evicted=${evicted.size} stream=${snap.activeStreamKey ?: "-"}"
                    )
                    if (evicted.isNotEmpty()) {
                        appendLog(
                            LogLevel.WARN,
                            "worker",
                            "滞留チャンクを破棄し再送信要求しました (${evicted.size}件): ${evicted.take(3).joinToString()}"
                        )
                    }
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:stall-report")
                        put("transferId", tid)
                        put("bufferedBytes", snap.bufferedBytes)
                        put("stage1Files", snap.stage1Files)
                        put("stage2Jobs", snap.stage2Jobs)
                        put("paused", snap.paused)
                        put("inFlightSha", snap.inFlightSha)
                        put("idleMs", snap.idleMs)
                        put("heapPct", snap.heapPct)
                        put("activeStreamKey", snap.activeStreamKey ?: "")
                        put("evictedCount", evicted.size)
                        put("unpaused", unpaused)
                    })
                }
            }

            "sync:stall-report" -> {
                if (_uiState.value.role != DeviceRole.SENDER) return
                lastReceiverHeartbeatAtMs = System.currentTimeMillis()
                val remotePaused = obj.optBoolean("paused", false)
                txPipeline?.setRemotePaused(remotePaused)
                val bufMb = obj.optLong("bufferedBytes", 0L) / (1024L * 1024L)
                val stage1 = obj.optInt("stage1Files", 0)
                val stage2 = obj.optInt("stage2Jobs", 0)
                val shaCnt = obj.optInt("inFlightSha", 0)
                val heapPct = obj.optInt("heapPct", 0)
                val idleSec = obj.optLong("idleMs", 0L) / 1000L
                val evictedCnt = obj.optInt("evictedCount", 0)
                val unpaused = obj.optBoolean("unpaused", false)
                val activeStream = obj.optString("activeStreamKey", "")
                _uiState.update { it.copy(writePaused = remotePaused) }
                appendLog(
                    LogLevel.WARN,
                    "sync",
                    "受信側診断: buf=${bufMb}MB stage1=${stage1} stage2=${stage2} sha=${shaCnt} paused=${remotePaused} heap=${heapPct}% idle=${idleSec}s unpaused=${unpaused} evicted=${evictedCnt} stream=${activeStream.ifEmpty { "-" }}"
                )
            }

            "sync:telemetry" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val m = obj.optJSONObject("metrics") ?: return
                val readQ = if (m.has("readBufferUsedBytes")) m.optLong("readBufferUsedBytes", 0L) else null
                val readBps = if (m.has("readBytesPerSec")) m.optLong("readBytesPerSec", 0L) else null
                val txBps = if (m.has("transportBytesPerSec")) m.optLong("transportBytesPerSec", 0L) else null
                val lanesJson = m.optJSONArray("lanes")
                if (lanesJson != null) {
                    val parsed = ArrayList<LaneStatusSnapshot>(lanesJson.length())
                    for (i in 0 until lanesJson.length()) {
                        val item = lanesJson.optJSONObject(i) ?: continue
                        parsed.add(
                            LaneStatusSnapshot(
                                laneIndex = item.optInt("lane", i),
                                open = item.optBoolean("open", false),
                                queueBytes = item.optLong("queuedBytes", 0L) + item.optLong("bufferedAmount", 0L),
                                totalSentBytes = item.optLong("totalSentBytes", 0L),
                                congested = item.optBoolean("congested", false),
                                bytesPerSec = item.optLong("bytesPerSec", 0L),
                                capacityBytes = item.optLong("capacityBytes", DataLaneManager.HIGH_WATER_PER_LANE)
                            )
                        )
                    }
                    remoteLaneSnapshots = parsed
                }
                _uiState.update {
                    it.copy(
                        readQueueBytes = readQ ?: it.readQueueBytes,
                        readSpeedBps = readBps ?: it.readSpeedBps,
                        speedBps = txBps ?: it.speedBps
                    )
                }
            }

            "file:ack" -> {
                val rel = obj.optString("relativePath")
                val status = obj.optString("status", "written")
                handleSenderAckItem(rel, status)
            }

            "file:ack-batch" -> {
                val items = obj.optJSONArray("acks") ?: obj.optJSONArray("items") ?: return
                for (i in 0 until items.length()) {
                    val item = items.optJSONObject(i) ?: continue
                    handleSenderAckItem(item.optString("relativePath"), item.optString("status", "written"))
                }
            }

            "sync:delete-files" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val arr = obj.optJSONArray("paths") ?: return
                val engine = safEngine ?: return
                scope.launch {
                    try {
                        var deleted = 0
                        val deletedPaths = ArrayList<String>()
                        for (i in 0 until arr.length()) {
                            val rel = arr.optString(i)
                            if (rel.isNotEmpty() && engine.deleteRelativeFile(rel)) {
                                localFilesByPath.remove(rel)
                                destManifest.remove(rel)
                                deletedPaths.add(rel)
                                deleted++
                            }
                        }
                        if (deleted > 0) {
                            deleteHashCacheEntriesAsync(DeviceRole.RECEIVER, activeTreeUri?.toString(), deletedPaths)
                            val nextList = localFilesByPath.values.sortedBy { it.relativePath }
                            localFiles = nextList
                            val nextTotal = nextList.sumOf { f -> f.size }
                            localTotalBytes.set(nextTotal)
                            val ver = localVersionGen.incrementAndGet()
                            _uiState.update {
                                it.copy(
                                    scannedCount = nextList.size,
                                    scannedTotalBytes = nextTotal,
                                    localFilesVersion = ver
                                )
                            }
                        }
                        sendControlJson(JSONObject().apply {
                            put("type", "sync:delete-ack")
                            put("deletedCount", deleted)
                        })
                    } catch (t: Throwable) {
                        appendLog(LogLevel.WARN, "sync", "受信先ファイル削除エラー: ${t.message ?: t.javaClass.simpleName}")
                    }
                }
            }

            "sync:verify-written" -> {
                val tid = obj.optString("transferId")
                val reqId = obj.optString("requestId")
                val items = obj.optJSONArray("items") ?: JSONArray()
                scope.launch { performPostWriteShaVerification(tid, reqId, items) }
            }

            "sync:verify-progress" -> {
                lastReceiverHeartbeatAtMs = System.currentTimeMillis()
                lastVerifyProgressAtMs = System.currentTimeMillis()
                val done = obj.optInt("done", 0)
                val total = obj.optInt("total", 0)
                val active = obj.optString("activePath", "")
                if (total > 0) {
                    _uiState.update {
                        it.copy(
                            progressPhase = "verifying",
                            phase = "SD一括SHA検証中 ($done/$total)",
                            activeFilePath = active.ifEmpty { it.activeFilePath }
                        )
                    }
                }
            }

            "sync:verify-result" -> {
                lastReceiverHeartbeatAtMs = System.currentTimeMillis()
                lastVerifyProgressAtMs = System.currentTimeMillis()
                val reqId = obj.optString("requestId")
                val verified = obj.optJSONArray("verifiedPaths") ?: JSONArray()
                val failed = obj.optJSONArray("failedItems") ?: JSONArray()
                val paths = List(verified.length()) { i -> verified.optString(i) }
                val failPaths = List(failed.length()) { i -> failed.optJSONObject(i)?.optString("relativePath") ?: "" }
                    .filter { it.isNotEmpty() }
                verifyWaiters.remove(reqId)?.complete(Triple(paths, failed.length(), failPaths))
            }

            "sync:complete" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                rxPipeline?.awaitHotVerifications()
                val engine = safEngine
                for ((k, v) in pendingWritten) destManifest[k] = v
                pendingWritten.clear()
                val unchanged = obj.optJSONArray("unchangedManifestUpdates")
                if (unchanged != null) {
                    for (i in 0 until unchanged.length()) {
                        val item = unchanged.optJSONObject(i) ?: continue
                        val me = ManifestEntry.fromJson(item)
                        destManifest[me.relativePath] = me
                    }
                }
                if (activeTransferUsedStaging) {
                    stagingManager.sealTransfer(currentTransferId)
                    activeTransferUsedStaging = false
                }
                val stillCommitting = stagingManager.hasPendingWork()
                if (!stillCommitting && engine != null) {
                    scope.launch {
                        try {
                            engine.writeManifest(destManifest)
                        } catch (t: Throwable) {
                            appendLog(LogLevel.WARN, "sync", "マニフェスト保存警告: ${t.message}")
                        }
                    }
                }
                if (!stillCommitting) {
                    SyncForegroundService.stop(appContext)
                } else {
                    SyncForegroundService.startOrUpdate(appContext, "受信完了 — バックグラウンドでSDカード保存中...")
                }
                val completedAt = System.currentTimeMillis()
                finalizeTransferStats(completedAt)
                val state = _uiState.value
                val startedAt = transferStartedAt.takeIf { it > 0L } ?: completedAt
                val summaryMeta = obj.optJSONObject("summaryMeta")
                val candidateCnt = summaryMeta?.optInt("candidateFiles", state.candidateFiles)
                    ?: state.candidateFiles.takeIf { it > 0 }
                    ?: state.scannedCount
                val retryCnt = maxOf(
                    receiverHashMismatchRetryCount.get(),
                    summaryMeta?.optInt("hashMismatchRetryCount", 0) ?: 0
                )
                val copiedCnt = receiverWrittenPaths.size.coerceAtLeast(state.completedFiles)
                val skippedCnt = summaryMeta?.optInt("unchangedCount", state.skippedFiles) ?: state.skippedFiles
                val failedCnt = summaryMeta?.optInt("verificationFailedFiles", state.failedFiles) ?: state.failedFiles
                val record = SyncRecord(
                    id = currentTransferId.ifEmpty { UUID.randomUUID().toString() },
                    role = DeviceRole.RECEIVER,
                    folderName = state.folderName,
                    peerName = state.partnerPeer?.deviceName ?: "送信元",
                    startedAt = startedAt,
                    completedAt = completedAt,
                    totalFilesScanned = candidateCnt,
                    candidateFiles = candidateCnt,
                    copiedFiles = copiedCnt,
                    skippedFiles = skippedCnt,
                    deletedFiles = 0,
                    hashMismatchRetryCount = retryCnt,
                    bytesTransferred = state.transferredBytes,
                    bytesSaved = summaryMeta?.optLong("bytesSaved", 0L) ?: 0L,
                    status = if (failedCnt == 0) "completed" else "error"
                )
                appendSyncHistory(record)
                val snapshotFiles = localFilesByPath.values.sortedBy { it.relativePath }
                localFiles = snapshotFiles
                val finalTotalBytes = snapshotFiles.sumOf { f -> f.size }
                localTotalBytes.set(finalTotalBytes)
                val ver = localVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        isBusy = false,
                        localActivePaths = emptyList(),
                        candidateFiles = candidateCnt,
                        completedFiles = copiedCnt,
                        skippedFiles = skippedCnt,
                        hashMismatchRetryCount = retryCnt,
                        scannedCount = snapshotFiles.size,
                        scannedTotalBytes = finalTotalBytes,
                        localFilesVersion = ver,
                        progressPhase = if (failedCnt == 0) "completed" else "error",
                        phase = "完了",
                        localFolders = DiffAndTreeEngine.buildFolderSummaries(snapshotFiles),
                        copyResult = CopyResultSummary(
                            id = record.id,
                            role = DeviceRole.RECEIVER,
                            status = if (failedCnt == 0) "completed" else "partial_error",
                            folderName = state.folderName,
                            peerName = state.partnerPeer?.deviceName ?: "送信元",
                            startedAt = startedAt,
                            completedAt = completedAt,
                            durationMs = (completedAt - startedAt).coerceAtLeast(0L),
                            totalFilesScanned = candidateCnt,
                            candidateFiles = candidateCnt,
                            totalSourceBytes = summaryMeta?.optLong("totalSourceBytes", state.scannedTotalBytes) ?: state.scannedTotalBytes,
                            totalFilesToCopy = summaryMeta?.optInt("transferFileCount", state.totalFilesToCopy) ?: state.totalFilesToCopy,
                            newCount = summaryMeta?.optInt("newCount", copiedCnt) ?: copiedCnt,
                            updatedCount = summaryMeta?.optInt("updatedCount", 0) ?: 0,
                            bytesToTransfer = summaryMeta?.optLong("bytesToTransfer", state.totalBytesToCopy) ?: state.totalBytesToCopy,
                            copiedFiles = copiedCnt,
                            skippedFiles = skippedCnt,
                            duplicateSkippedFiles = 0,
                            deletedFiles = 0,
                            failedFiles = failedCnt,
                            hashMismatchRetryCount = retryCnt,
                            bytesTransferred = state.transferredBytes,
                            bytesSaved = summaryMeta?.optLong("bytesSaved", 0L) ?: 0L,
                            verifiedFiles = copiedCnt,
                            reCopiedFiles = retryCnt,
                            verificationFailedFiles = failedCnt
                        )
                    )
                }
                appendLog(
                    LogLevel.SUCCESS,
                    "sync",
                    "受信・マニフェスト保存完了 (候補 ${candidateCnt}件 / 実コピー ${copiedCnt}件 / スキップ ${skippedCnt}件 / SHA再送 ${retryCnt}件)"
                )
            }

            "sync:cancel" -> {
                txPipeline?.cancel()
                rxPipeline?.reset("")
                stagingManager.cancelAndCleanup()
                SyncForegroundService.stop(appContext)
                finalizeTransferStats(System.currentTimeMillis())
                if (_uiState.value.role == DeviceRole.RECEIVER && receiverWrittenPaths.isNotEmpty()) {
                    val snapshotFiles = localFilesByPath.values.sortedBy { it.relativePath }
                    localFiles = snapshotFiles
                    val totalBytes = snapshotFiles.sumOf { f -> f.size }
                    localTotalBytes.set(totalBytes)
                    val ver = localVersionGen.incrementAndGet()
                    _uiState.update {
                        it.copy(
                            isBusy = false,
                            localActivePaths = emptyList(),
                            scannedCount = snapshotFiles.size,
                            scannedTotalBytes = totalBytes,
                            localFilesVersion = ver,
                            localFolders = DiffAndTreeEngine.buildFolderSummaries(snapshotFiles),
                            progressPhase = "idle",
                            phase = "キャンセル"
                        )
                    }
                } else {
                    _uiState.update {
                        it.copy(
                            isBusy = false,
                            localActivePaths = emptyList(),
                            progressPhase = "idle",
                            phase = "キャンセル"
                        )
                    }
                }
                appendLog(LogLevel.WARN, "sync", "相手端末から転送がキャンセルされました")
            }
        }
    }

    private fun runTransferStallWatchdog() {
        val state = _uiState.value
        val sid = state.sessionId ?: return
        val tid = currentTransferId
        if (!state.isBusy || tid.isEmpty() || state.progressPhase != "transferring") return
        val now = System.currentTimeMillis()

        if (state.role == DeviceRole.SENDER) {
            val pipeline = txPipeline ?: return
            val snap = pipeline.getStallSnapshot()
            val openLanes = laneManager.openLaneCount()

            if (openLanes == 0 && (now - lastLaneReconnectAttemptAtMs) >= 8_000L) {
                lastLaneReconnectAttemptAtMs = now
                val laneBase = when (activeControlTransport) {
                    ActiveControlTransport.P2P_CLIENT -> {
                        val h = activeP2pTargetHost ?: state.partnerPeer?.host
                        val pt = activeP2pTargetPort ?: state.partnerPeer?.port
                        if (isValidWsHostPort(h, pt)) "ws://${h!!.trim()}:$pt" else ""
                    }
                    ActiveControlTransport.RELAY -> toWsBase(state.serverUrl)
                    else -> ""
                }
                if (laneBase.startsWith("ws://") || laneBase.startsWith("wss://")) {
                    appendLog(LogLevel.WARN, "ws", "データレーンが全断のため自動再接続を試行します: $laneBase")
                    laneManager.connect(laneBase, sid, deviceId)
                } else {
                    appendLog(LogLevel.WARN, "ws", "データレーンが全断です（接続先待機中 / transport=${activeControlTransport.name}）")
                }
            }

            if (snap.remotePaused && snap.pausedForMs >= 6_000L) {
                if (now - lastStallProbeSentAtMs >= 6_000L) {
                    lastStallProbeSentAtMs = now
                    appendLog(
                        LogLevel.WARN,
                        "sync",
                        "受信側の一時停止が ${snap.pausedForMs / 1000L}秒継続しているため診断プローブを送信します (unresolved=${snap.unresolvedCount})"
                    )
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:stall-probe")
                        put("transferId", tid)
                    })
                }
                if (snap.pausedForMs >= 18_000L) {
                    pipeline.forceUnpause()
                    _uiState.update { it.copy(writePaused = false) }
                    appendLog(
                        LogLevel.WARN,
                        "sync",
                        "受信側一時停止が18秒以上継続したため一時停止を自動解除して復旧を試行します"
                    )
                }
            }

            val stalledProgress = snap.idleSinceProgressMs >= 10_000L
            val stalledAck = snap.idleSinceAckMs >= 12_000L
            if ((stalledProgress || stalledAck) && snap.unresolvedCount > 0) {
                if (now - lastStallWarnLogAtMs >= 8_000L) {
                    lastStallWarnLogAtMs = now
                    val sample = snap.sampleUnresolvedPaths.joinToString()
                    appendLog(
                        LogLevel.WARN,
                        "sync",
                        "転送停滞を検出: progressIdle=${snap.idleSinceProgressMs / 1000L}s ackIdle=${snap.idleSinceAckMs / 1000L}s paused=${snap.remotePaused} lanes=${openLanes} queuedRead=${snap.queuedReadBytes / 1024L}KB pending=${snap.pendingFileCount} reading=${snap.activeReadingCount} unresolved=${snap.unresolvedCount} sample=[$sample]"
                    )
                }
                if (now - lastStallProbeSentAtMs >= 8_000L) {
                    lastStallProbeSentAtMs = now
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:stall-probe")
                        put("transferId", tid)
                    })
                }
            }

            if (snap.pendingFileCount == 0 &&
                snap.activeReadingCount == 0 &&
                snap.queuedReadBytes == 0L &&
                snap.unresolvedCount > 0 &&
                snap.idleSinceAckMs >= 14_000L
            ) {
                if (stallRecoveryRounds < 3) {
                    stallRecoveryRounds++
                    val (retried, failed) = pipeline.reenqueueUnresolvedFiles(maxCount = 64)
                    appendLog(
                        LogLevel.WARN,
                        "sync",
                        "ACK未着ファイルの自動復旧を実行 (#${stallRecoveryRounds}/3): 再送信=${retried.size}件 / 失敗確定=${failed.size}件"
                    )
                }
            }

            val rxSilentMs = if (lastReceiverHeartbeatAtMs > 0L) now - lastReceiverHeartbeatAtMs else now - transferStartedAt
            if (snap.idleSinceAckMs >= 45_000L && rxSilentMs >= 25_000L && snap.unresolvedCount > 0) {
                appendLog(
                    LogLevel.ERROR,
                    "sync",
                    "受信側の応答停止を検出したため転送を安全に中断します (ackIdle=${snap.idleSinceAckMs / 1000L}s, rxSilent=${rxSilentMs / 1000L}s, unresolved=${snap.unresolvedCount})"
                )
                pipeline.cancel()
                SyncForegroundService.stop(appContext)
                finalizeTransferStats(now)
                _uiState.update {
                    it.copy(
                        isBusy = false,
                        localActivePaths = emptyList(),
                        progressPhase = "error",
                        phase = "受信側応答停止（自動中断）"
                    )
                }
            }
        } else if (state.role == DeviceRole.RECEIVER) {
            val pipeline = rxPipeline ?: return
            val snap = pipeline.getStallSnapshot()
            if (snap.paused && snap.stage2Jobs == 0 && snap.idleMs >= 4_000L) {
                val unpaused = pipeline.forceRefreshFlowControlAndTrim()
                appendLog(
                    LogLevel.WARN,
                    "worker",
                    "受信側の待機ロック状態を検出したためバッファ解放とフロー制御再通知を実行しました (unpaused=$unpaused, heap=${snap.heapPct}%, stage1=${snap.stage1Files})"
                )
            }
            if (snap.stage1Files > 0 && snap.idleMs >= 15_000L) {
                val evicted = pipeline.evictStalledIncomingFiles(15_000L)
                if (evicted.isNotEmpty()) {
                    appendLog(
                        LogLevel.WARN,
                        "worker",
                        "受信側で滞留した未完了ファイルを破棄し再送信を要求しました (${evicted.size}件): ${evicted.take(3).joinToString()}"
                    )
                }
            }
            if (snap.idleMs >= 20_000L && now - lastReceiverStallLogAtMs >= 15_000L) {
                lastReceiverStallLogAtMs = now
                val bufMb = snap.bufferedBytes / (1024L * 1024L)
                appendLog(
                    LogLevel.WARN,
                    "worker",
                    "受信停滞を検出: buf=${bufMb}MB stage1=${snap.stage1Files} stage2=${snap.stage2Jobs} sha=${snap.inFlightSha} paused=${snap.paused} heap=${snap.heapPct}% idle=${snap.idleMs / 1000L}s stream=${snap.activeStreamKey ?: "-"}"
                )
            }
        }
    }

    private fun handleSenderAckItem(relPath: String, status: String) {
        if (relPath.isEmpty()) return
        lastReceiverHeartbeatAtMs = System.currentTimeMillis()
        when (status) {
            "hash_mismatch" -> {
                ackedPaths.remove(relPath)
                computedSourceHashes.remove(relPath)
                deleteHashCacheEntriesAsync(DeviceRole.SENDER, activeTreeUri?.toString(), listOf(relPath))
                val retried = txPipeline?.retryHashMismatch(relPath) == true
                if (!retried) {
                    txMismatchFailedPaths.add(relPath)
                }
                val retryTotal = txPipeline?.getHashMismatchRetryCount()
                    ?: (_uiState.value.hashMismatchRetryCount + if (retried) 1 else 0)
                _uiState.update {
                    it.copy(
                        completedFiles = ackedPaths.size,
                        failedFiles = txMismatchFailedPaths.size,
                        hashMismatchRetryCount = retryTotal
                    )
                }
                appendLog(
                    LogLevel.WARN,
                    "sync",
                    if (retried) "受信先SHA不一致のため未送信状態へ戻し再送信します: $relPath"
                    else "SHA不一致再送信の上限に達しました: $relPath"
                )
            }
            "error" -> {
                ackedPaths.remove(relPath)
                txPipeline?.markFileFailed(relPath)
                txMismatchFailedPaths.add(relPath)
                _uiState.update {
                    it.copy(
                        completedFiles = ackedPaths.size,
                        failedFiles = txMismatchFailedPaths.size
                    )
                }
            }
            else -> {
                ackedPaths.add(relPath)
                txMismatchFailedPaths.remove(relPath)
                txPipeline?.markFileAcked(relPath)
                _uiState.update {
                    it.copy(
                        completedFiles = ackedPaths.size,
                        failedFiles = txMismatchFailedPaths.size
                    )
                }
            }
        }
    }

    private fun sendLocalTree() {
        val state = _uiState.value
        val sid = state.sessionId ?: return
        if (state.folderName.isEmpty()) return
        val now = System.currentTimeMillis()
        val emptySnapshot = localEmptyDirSet.sorted()
        val dedupeKey = "$sid|${state.role.wireValue}|${state.folderName}|${state.localFilesVersion}|${emptySnapshot.size}"
        if (dedupeKey == lastTreeSentKey && now - lastTreeSentAtMs < 1_500L) {
            return
        }
        lastTreeSentKey = dedupeKey
        lastTreeSentAtMs = now

        val snapshotFiles = localFiles.take(8000)
        val roleWire = state.role.wireValue
        val folderName = state.folderName
        scope.launch(Dispatchers.Default) {
            try {
                if (_uiState.value.sessionId != sid) return@launch
                val arr = JSONArray()
                for (f in snapshotFiles) {
                    arr.put(JSONObject().apply {
                        put("relativePath", f.relativePath)
                        put("size", f.size)
                        put("lastModified", f.lastModified)
                    })
                }
                sendControlJson(JSONObject().apply {
                    put("type", "sync:tree")
                    put("role", roleWire)
                    put("folderName", folderName)
                    put("files", arr)
                    put("emptyDirs", JSONArray(emptySnapshot))
                })
            } catch (t: Throwable) {
                appendLog(LogLevel.WARN, "sync", "ファイル一覧送信エラー: ${t.message ?: t.javaClass.simpleName}")
            }
        }
    }

    private fun sendAvailableFolders() {
        val state = _uiState.value
        if (state.sessionId == null) return
        val seen = LinkedHashSet<String>()
        for (p in state.savedProfiles) {
            if (p.role == state.role && p.folderName.isNotBlank()) seen.add(p.folderName.trim())
        }
        for (p in state.savedProfiles) {
            if (p.folderName.isNotBlank()) seen.add(p.folderName.trim())
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:available-folders")
            put("role", state.role.wireValue)
            put("folders", JSONArray(seen.toList()))
        })
    }

    fun requestRemoteFolderSwitch(folderName: String) {
        val clean = folderName.trim()
        if (clean.isEmpty()) return
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) return
        if (!state.remoteFolderName.equals(clean, ignoreCase = true)) {
            _uiState.update { s ->
                s.copy(
                    folderError = null,
                    partnerPeer = s.partnerPeer?.copy(ready = false)
                )
            }
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:request-switch-folder")
            put("requestId", UUID.randomUUID().toString())
            put("folderName", clean)
        })
    }

    private fun sendDestIndex(requestId: String) {
        val mObj = JSONObject()
        for ((k, v) in destManifest) mObj.put(k, v.toJson())
        sendControlJson(JSONObject().apply {
            put("type", "sync:dest-manifest-fast")
            put("requestId", requestId)
            put("destManifest", mObj)
            put("destScanDone", _uiState.value.scanDone)
        })
        val snapshot = localFilesByPath.values.toList()
        val chunkLimit = 400
        for (i in snapshot.indices step chunkLimit) {
            val end = (i + chunkLimit).coerceAtMost(snapshot.size)
            val arr = JSONArray()
            for (j in i until end) {
                val f = snapshot[j]
                arr.put(JSONObject().apply {
                    put("relativePath", f.relativePath)
                    put("size", f.size)
                    put("lastModified", f.lastModified)
                    if (!f.hash.isNullOrEmpty()) put("hash", f.hash)
                })
            }
            sendControlJson(JSONObject().apply {
                put("type", "sync:dest-index-chunk")
                put("requestId", requestId)
                put("files", arr)
            })
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:dest-index-end")
            put("requestId", requestId)
        })
    }

    /**
     * Final post-write SHA-256 verification reusing hot-cache verification results from
     * ReceiverWritePipeline (SyncBridge-ShaRx) where already verified, and deleting any mismatched file.
     */
    private fun performPostWriteShaVerification(transferId: String, requestId: String, items: JSONArray) {
        val engine = safEngine ?: return
        _uiState.update {
            it.copy(
                progressPhase = "verifying",
                phase = "書込後 SHA-256 検証確認中..."
            )
        }
        rxPipeline?.awaitHotVerifications()
        val total = items.length()
        val verifiedList = Collections.synchronizedList(ArrayList<String>(total))
        val failedList = Collections.synchronizedList(ArrayList<JSONObject>())
        val verifiedCacheUpdates = Collections.synchronizedList(ArrayList<HashCacheEntryInput>())
        val failedCacheDeletes = Collections.synchronizedList(ArrayList<String>())

        if (total > 0) {
            val tasks = ArrayList<JSONObject>(total)
            for (i in 0 until total) tasks.add(items.getJSONObject(i))

            val isStagingVerify = activeTransferUsedStaging || stagingManager.isStagingActive()
            // Strictly 1 worker for sequential post-copy SD readback (zero seek thrashing!).
            val workers = 1
            val pool = Executors.newFixedThreadPool(workers) { r ->
                Thread(r, "SyncBridge-ShaVerify").apply { isDaemon = true }
            }
            val nextIdx = AtomicInteger(0)
            val doneCounter = AtomicInteger(0)
            val lastProgressSentAt = AtomicLong(System.currentTimeMillis())
            val latch = CountDownLatch(workers)

            if (!isStagingVerify) {
                appendLog(LogLevel.INFO, "sync", "全件コピー完了 — SDカード一括SHA-256検証を逐次実行します (${total}件)")
            }

            for (w in 0 until workers) {
                pool.execute {
                    try {
                        while (true) {
                            val idx = nextIdx.getAndIncrement()
                            if (idx >= tasks.size) break
                            val it = tasks[idx]
                            val relPath = it.optString("relativePath")
                            val expectedSize = it.optLong("expectedSize", 0L)
                            val expectedHash = it.optString("expectedHash", "")
                            try {
                                val cached = if (isStagingVerify) {
                                    // Instant confirmation from inline SHA on fast internal flash!
                                    rxPipeline?.consumeVerifiedHash(relPath)
                                        ?: localFilesByPath[relPath]
                                            ?.takeIf { !it.hash.isNullOrEmpty() && it.size == expectedSize }
                                            ?.let { it.size to it.hash!! }
                                } else {
                                    null
                                }
                                val (actualSize, actualHash) = if (cached != null) {
                                    cached
                                } else {
                                    engine.computeSha256Direct(relPath, directPool, expectedSize)
                                }
                                if (actualSize == expectedSize && (expectedHash.isEmpty() || expectedHash == actualHash)) {
                                    verifiedList.add(relPath)
                                    val pending = pendingWritten[relPath]
                                    if (!isStagingVerify) {
                                        if (pending != null) {
                                            destManifest[relPath] = pending.copy(sourceHash = actualHash)
                                        }
                                        pendingWritten.remove(relPath)
                                        val mtime = localFilesByPath[relPath]?.lastModified
                                            ?: pending?.destLastModifiedAtBackup
                                            ?: System.currentTimeMillis()
                                        localFilesByPath[relPath] = FileEntryMeta(relPath, actualSize, mtime, actualHash)
                                        if (actualHash.isNotEmpty()) {
                                            verifiedCacheUpdates.add(
                                                HashCacheEntryInput(
                                                    relativePath = relPath,
                                                    size = actualSize,
                                                    lastModified = mtime,
                                                    sha256 = actualHash
                                                )
                                            )
                                        }
                                    }
                                } else {
                                    if (!isStagingVerify) {
                                        engine.deleteRelativeFile(relPath)
                                        destManifest.remove(relPath)
                                        pendingWritten.remove(relPath)
                                        localFilesByPath.remove(relPath)
                                        receiverWrittenPaths.remove(relPath)
                                        failedCacheDeletes.add(relPath)
                                    }
                                    failedList.add(JSONObject().apply {
                                        put("relativePath", relPath)
                                        put("reason", "SHA-256 またはサイズ不一致")
                                        put("expectedSize", expectedSize)
                                        put("actualSize", actualSize)
                                    })
                                }
                            } catch (t: Throwable) {
                                if (!isStagingVerify) {
                                    try { engine.deleteRelativeFile(relPath) } catch (_: Throwable) {}
                                    destManifest.remove(relPath)
                                    localFilesByPath.remove(relPath)
                                    receiverWrittenPaths.remove(relPath)
                                    failedCacheDeletes.add(relPath)
                                }
                                failedList.add(JSONObject().apply {
                                    put("relativePath", relPath)
                                    put("reason", t.message ?: "検証失敗")
                                    put("expectedSize", expectedSize)
                                })
                            }
                            val done = doneCounter.incrementAndGet()
                            val nowP = System.currentTimeMillis()
                            val prevP = lastProgressSentAt.get()
                            if (!isStagingVerify && (nowP - prevP >= 2500L || done == total) && lastProgressSentAt.compareAndSet(prevP, nowP)) {
                                _uiState.update { st ->
                                    st.copy(
                                        progressPhase = "verifying",
                                        phase = "SD一括SHA検証中 ($done/$total)",
                                        activeFilePath = relPath
                                    )
                                }
                                sendControlJson(JSONObject().apply {
                                    put("type", "sync:verify-progress")
                                    put("transferId", transferId)
                                    put("requestId", requestId)
                                    put("done", done)
                                    put("total", total)
                                    put("activePath", relPath)
                                })
                            }
                        }
                    } catch (_: Throwable) {
                    } finally {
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

        if (verifiedCacheUpdates.isNotEmpty()) {
            persistHashCacheEntriesAsync(
                role = DeviceRole.RECEIVER,
                rootFolder = activeTreeUri?.toString(),
                rootFolderName = _uiState.value.folderName,
                entries = verifiedCacheUpdates.toList()
            )
        }
        if (failedCacheDeletes.isNotEmpty()) {
            deleteHashCacheEntriesAsync(
                role = DeviceRole.RECEIVER,
                rootFolder = activeTreeUri?.toString(),
                relativePaths = failedCacheDeletes.toList()
            )
        }

        val verified = JSONArray()
        for (p in verifiedList) verified.put(p)
        val failed = JSONArray()
        for (f in failedList) failed.put(f)

        sendControlJson(JSONObject().apply {
            put("type", "sync:verify-result")
            put("transferId", transferId)
            put("requestId", requestId)
            put("verifiedPaths", verified)
            put("failedItems", failed)
        })
    }

    private fun sendAnnounce() {
        val state = _uiState.value
        if (!state.relayEnabled) return
        controlWs?.send(JSONObject().apply {
            put("type", "peer:announce")
            put("deviceId", deviceId)
            put("tabId", tabId)
            put("role", state.role.wireValue)
            put("deviceName", state.deviceName)
            if (state.folderName.isNotEmpty()) put("folderName", state.folderName)
            put("storageMode", "saf-native")
            put("ready", state.scanDone)
            put("fileCount", state.scannedCount)
            put("totalBytes", state.scannedTotalBytes)
        }.toString())
    }

    private fun sendPeerUpdate(forcePartnerFlip: Boolean = false) {
        val state = _uiState.value
        p2pNode.updateSelfState(buildSelfBeaconState())
        val payload = JSONObject().apply {
            put("type", "peer:update")
            put("role", state.role.wireValue)
            put("deviceName", state.deviceName)
            if (state.folderName.isNotEmpty()) put("folderName", state.folderName)
            put("storageMode", "saf-native")
            put("ready", state.scanDone)
            put("fileCount", state.scannedCount)
            put("totalBytes", state.scannedTotalBytes)
            if (forcePartnerFlip) put("roleSwap", true)
        }
        if (state.relayEnabled) {
            controlWs?.send(payload.toString())
        }
        if (activeControlTransport == ActiveControlTransport.P2P_CLIENT ||
            activeControlTransport == ActiveControlTransport.P2P_HOST
        ) {
            sendControlJson(payload)
        }
    }

    private fun sendControlJson(obj: JSONObject) {
        try {
            when (activeControlTransport) {
                ActiveControlTransport.P2P_CLIENT -> p2pControlWs?.send(obj.toString())
                ActiveControlTransport.P2P_HOST -> p2pNode.sendHostControlJson(activeP2pHostConnId, obj)
                ActiveControlTransport.RELAY -> {
                    if (_uiState.value.relayEnabled) controlWs?.send(obj.toString())
                }
                ActiveControlTransport.NONE -> {
                    if (_uiState.value.relayEnabled) controlWs?.send(obj.toString())
                }
            }
        } catch (_: Throwable) {
        }
    }

    fun getLocalFilesSliceJson(offset: Int, limit: Int): String {
        val snapshot = localFiles
        if (offset < 0 || offset >= snapshot.size || limit <= 0) return "[]"
        val end = (offset + limit).coerceAtMost(snapshot.size)
        val arr = JSONArray()
        for (i in offset until end) {
            arr.put(snapshot[i].toWebJson())
        }
        return arr.toString()
    }

    fun getRemoteFilesSliceJson(offset: Int, limit: Int): String {
        val snapshot = remoteFilesList
        if (offset < 0 || offset >= snapshot.size || limit <= 0) return "[]"
        val end = (offset + limit).coerceAtMost(snapshot.size)
        val arr = JSONArray()
        for (i in offset until end) {
            arr.put(snapshot[i].toWebJson())
        }
        return arr.toString()
    }

    fun getSecondaryLocalFilesSliceJson(offset: Int, limit: Int): String {
        val snapshot = secondaryFiles
        if (offset < 0 || offset >= snapshot.size || limit <= 0) return "[]"
        val end = (offset + limit).coerceAtMost(snapshot.size)
        val arr = JSONArray()
        for (i in offset until end) {
            arr.put(snapshot[i].toWebJson())
        }
        return arr.toString()
    }

    private fun attemptInitialSecondaryAutoRestore() {
        val profiles = _uiState.value.savedProfiles
        if (profiles.isEmpty()) return
        val persistedAll = getPersistedTreeUriSet(DeviceRole.SENDER, refresh = false) +
            getPersistedTreeUriSet(DeviceRole.RECEIVER, refresh = false)
        val hasAll = _uiState.value.hasAllFilesAccess
        val savedSecId = persistence.getLastSecondaryProfileId()
        val candidate = profiles.find { it.id == savedSecId }
            ?: profiles.firstOrNull { it.id != _uiState.value.activeProfileId }
            ?: profiles.firstOrNull()
        if (candidate != null && (hasAll || persistedAll.contains(candidate.treeUriString))) {
            selectSecondaryFolderUri(Uri.parse(candidate.treeUriString), existingProfileId = candidate.id)
        }
    }

    fun selectSecondaryProfileById(profileId: String) {
        val profile = _uiState.value.savedProfiles.find { it.id == profileId } ?: return
        selectSecondaryFolderUri(Uri.parse(profile.treeUriString), existingProfileId = profile.id)
    }

    fun rescanSecondaryFolder() {
        val uri = secondaryTreeUri ?: _uiState.value.secondaryProfileId?.let { pid ->
            _uiState.value.savedProfiles.find { it.id == pid }?.treeUriString?.let {
                try { Uri.parse(it) } catch (_: Throwable) { null }
            }
        } ?: return
        selectSecondaryFolderUri(uri, existingProfileId = _uiState.value.secondaryProfileId)
    }

    fun selectSecondaryFolderUri(treeUri: Uri, existingProfileId: String? = null) {
        val myGen = secondaryScanGen.incrementAndGet()
        val isSame = (secondaryTreeUri == treeUri)
        if (!isSame) {
            secondaryEmptyDirSet.clear()
        }
        secondaryTreeUri = treeUri
        _uiState.update {
            it.copy(
                secondaryFolderName = if (isSame && it.secondaryFolderName.isNotEmpty()) it.secondaryFolderName else "走査中...",
                secondaryScanning = true,
                secondaryEmptyDirs = if (isSame) secondaryEmptyDirSet.sorted() else emptyList()
            )
        }
        scope.launch(Dispatchers.IO) {
            if (secondaryScanGen.get() != myGen) return@launch
            try {
                refreshPersistedUriCache()
                val hasAllFiles = StorageSafEngine.hasAllFilesAccess(appContext)
                val existing = secondarySafEngine
                val engine = if (existing != null && existing.matchesTreeAndMode(treeUri, hasAllFiles)) {
                    existing.clearCaches()
                    existing
                } else {
                    StorageSafEngine(appContext, treeUri).also { secondarySafEngine = it }
                }
                val rootName = engine.getRootFolderName()
                _uiState.update { it.copy(secondaryFolderName = rootName) }

                val skipHidden = _uiState.value.options.skipHiddenFiles
                val files = engine.scanAllFiles(
                    skipHidden = skipHidden,
                    isCancelled = { secondaryScanGen.get() != myGen },
                    onBatch = { c, tb ->
                        if (secondaryScanGen.get() == myGen) {
                            _uiState.update { s ->
                                s.copy(secondaryScannedCount = c, secondaryScannedTotalBytes = tb)
                            }
                        }
                    }
                )
                if (secondaryScanGen.get() != myGen) return@launch

                secondaryFilesByPath.clear()
                var totalBytes = 0L
                for (f in files) {
                    secondaryFilesByPath[f.relativePath] = f
                    totalBytes += f.size
                }
                secondaryFiles = files

                // Ensure this folder is also saved in savedProfiles for quick switching
                val uriStr = treeUri.toString()
                val curProfiles = _uiState.value.savedProfiles
                val matchedProfile = existingProfileId?.let { id -> curProfiles.find { it.id == id } }
                    ?: curProfiles.find { it.treeUriString == uriStr }
                val finalProfileId: String
                val nextProfiles: List<SavedFolderProfile>
                if (matchedProfile != null) {
                    finalProfileId = matchedProfile.id
                    nextProfiles = curProfiles.map {
                        if (it.id == matchedProfile.id) {
                            it.copy(
                                folderName = rootName,
                                lastFileCount = files.size,
                                lastTotalBytes = totalBytes
                            )
                        } else it
                    }
                } else {
                    finalProfileId = UUID.randomUUID().toString()
                    val created = SavedFolderProfile(
                        id = finalProfileId,
                        role = _uiState.value.role,
                        folderName = rootName,
                        treeUriString = uriStr,
                        lastSyncAt = 0L,
                        lastFileCount = files.size,
                        lastTotalBytes = totalBytes,
                        createdAt = System.currentTimeMillis()
                    )
                    nextProfiles = (listOf(created) + curProfiles).take(32)
                }
                persistence.saveProfiles(nextProfiles)
                persistence.saveLastSecondaryProfileId(finalProfileId)

                val ver = secondaryVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        secondaryFolderName = rootName,
                        secondaryProfileId = finalProfileId,
                        secondaryScannedCount = files.size,
                        secondaryScannedTotalBytes = totalBytes,
                        secondaryScanning = false,
                        secondaryFilesVersion = ver,
                        savedProfiles = nextProfiles
                    )
                }
                appendLog(LogLevel.INFO, "scan", "右ペイン(自端末)スキャン完了: $rootName (${files.size}件)")
            } catch (t: Throwable) {
                if (secondaryScanGen.get() == myGen) {
                    _uiState.update {
                        it.copy(
                            secondaryScanning = false,
                            folderError = "右ペインフォルダの読み込みに失敗しました: ${t.message ?: t.javaClass.simpleName}"
                        )
                    }
                }
            }
        }
    }

    fun listZipEntriesJson(side: String, zipRelativePath: String): String {
        val engine = if (side == "right") secondarySafEngine else safEngine
        if (engine == null) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "対象フォルダが開かれていません")
                put("entries", JSONArray())
            }.toString()
        }
        return try {
            val entries = engine.listZipEntries(zipRelativePath)
            val arr = JSONArray()
            for (e in entries) {
                arr.put(JSONObject().apply {
                    put("entryPath", e.entryPath)
                    put("size", e.size)
                    put("lastModified", e.lastModified)
                    put("isDirectory", e.isDirectory)
                })
            }
            JSONObject().apply {
                put("ok", true)
                put("entries", arr)
            }.toString()
        } catch (t: Throwable) {
            JSONObject().apply {
                put("ok", false)
                put("error", t.message ?: "ZIPの読み込みに失敗しました")
                put("entries", JSONArray())
            }.toString()
        }
    }

    fun createLocalDirOnSideJson(side: String, parentPath: String, name: String): String {
        val isRight = (side == "right")
        val engine = if (isRight) secondarySafEngine else safEngine
        if (engine == null) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "対象フォルダが選択されていません")
            }.toString()
        }
        return try {
            val createdRel = engine.createSubDirectory(parentPath, name)
            if (isRight) {
                secondaryEmptyDirSet.add(createdRel)
                val ver = secondaryVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        secondaryFilesVersion = ver,
                        secondaryEmptyDirs = secondaryEmptyDirSet.sorted()
                    )
                }
            } else {
                localEmptyDirSet.add(createdRel)
                val ver = localVersionGen.incrementAndGet()
                _uiState.update {
                    it.copy(
                        localFilesVersion = ver,
                        localEmptyDirs = localEmptyDirSet.sorted()
                    )
                }
                sendLocalTree()
            }
            // If both local panes point to the exact same folder URI, reflect the new folder on both sides
            if (activeTreeUri != null && activeTreeUri == secondaryTreeUri) {
                localEmptyDirSet.add(createdRel)
                secondaryEmptyDirSet.add(createdRel)
                _uiState.update {
                    it.copy(
                        localFilesVersion = localVersionGen.incrementAndGet(),
                        secondaryFilesVersion = secondaryVersionGen.incrementAndGet(),
                        localEmptyDirs = localEmptyDirSet.sorted(),
                        secondaryEmptyDirs = secondaryEmptyDirSet.sorted()
                    )
                }
            }
            appendLog(LogLevel.SUCCESS, "sync", "新規フォルダを作成しました: $createdRel")
            JSONObject().apply {
                put("ok", true)
                put("createdPath", createdRel)
            }.toString()
        } catch (t: Throwable) {
            val err = t.message ?: "フォルダ作成に失敗しました"
            appendLog(LogLevel.WARN, "sync", "フォルダ作成失敗: $err")
            JSONObject().apply {
                put("ok", false)
                put("error", err)
            }.toString()
        }
    }

    fun requestRemoteCreateDir(parentPath: String, name: String) {
        val cleanName = name.trim()
        if (cleanName.isEmpty()) return
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) {
            _uiState.update { it.copy(folderError = "相手端末と連携していないためリモートフォルダを作成できません") }
            return
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:create-dir")
            put("requestId", UUID.randomUUID().toString())
            put("parentPath", parentPath.trim('/'))
            put("name", cleanName)
        })
    }

    fun cancelLocalOp() {
        localOpCancelled.set(true)
        localOpJob?.cancel()
    }

    /**
     * Direct local self-device copy / move / ZIP extraction between left and right panes.
     * NEVER uses InternalStagingManager (writes directly to SD card / destination storage).
     */
    fun copyOrMoveLocalBetweenPanesJson(requestJson: String): String {
        val cur = _uiState.value
        if (cur.localOpActive) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "他のローカルファイル操作が実行中です")
            }.toString()
        }
        val req = try {
            JSONObject(requestJson)
        } catch (_: Throwable) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "リクエスト形式が無効です")
            }.toString()
        }
        val srcSide = req.optString("sourceSide", "left")
        val destSide = req.optString("destSide", "right")
        val move = req.optBoolean("move", false)
        val zipSourcePath = req.optString("zipSourcePath", "").takeIf { it.isNotBlank() }
        val destDirPrefix = req.optString("destDirPrefix", "").trim('/')
        val itemsArr = req.optJSONArray("items") ?: JSONArray()
        val items = ArrayList<LocalDualFilerOps.CopyItemSpec>(itemsArr.length())
        for (i in 0 until itemsArr.length()) {
            val o = itemsArr.optJSONObject(i) ?: continue
            val rel = o.optString("relativePath", "").trim('/')
            if (rel.isEmpty()) continue
            items.add(
                LocalDualFilerOps.CopyItemSpec(
                    relativePath = rel,
                    isFolder = o.optBoolean("isFolder", false),
                    destRelativePath = o.optString("destRelativePath", "").trim('/'),
                    sourceLastModified = o.optLong("lastModified", 0L)
                )
            )
        }
        if (items.isEmpty()) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "対象ファイルが選択されていません")
            }.toString()
        }

        val srcEngine = if (srcSide == "right") secondarySafEngine else safEngine
        val destEngine = if (destSide == "right") secondarySafEngine else safEngine
        if (srcEngine == null || destEngine == null) {
            return JSONObject().apply {
                put("ok", false)
                put("error", "コピー元または保存先フォルダが開かれていません")
            }.toString()
        }
        val srcTreeUri = if (srcSide == "right") secondaryTreeUri else activeTreeUri
        val destTreeUri = if (destSide == "right") secondaryTreeUri else activeTreeUri
        val sameTree = (srcTreeUri != null && srcTreeUri == destTreeUri)
        val srcAllFiles = if (srcSide == "right") secondaryFiles else localFiles
        val opts = cur.options
        val effectiveMove = move && zipSourcePath == null

        localOpCancelled.set(false)
        val actionLabel = when {
            zipSourcePath != null -> "ZIPから直接展開中..."
            effectiveMove -> "ローカル直接移動中..."
            else -> "ローカル直接コピー中..."
        }
        _uiState.update {
            it.copy(
                localOpActive = true,
                localOpMessage = actionLabel,
                localOpDone = 0,
                localOpTotal = items.size,
                folderError = null
            )
        }

        localOpJob = scope.launch(Dispatchers.IO) {
            try {
                val res = LocalDualFilerOps.copyOrMoveDirect(
                    srcEngine = srcEngine,
                    destEngine = destEngine,
                    sameTree = sameTree,
                    srcAllFiles = srcAllFiles,
                    items = items,
                    move = effectiveMove,
                    zipSourcePath = zipSourcePath,
                    destDirPrefix = destDirPrefix,
                    preserveTimestamp = opts.preserveTimestamp,
                    preferCaptureTimestamp = opts.preferMediaCaptureTimestamp,
                    bufferPool = directPool,
                    isCancelled = { localOpCancelled.get() },
                    onProgress = { done, total, activePath ->
                        _uiState.update { s ->
                            s.copy(
                                localOpDone = done,
                                localOpTotal = total,
                                localOpMessage = "$actionLabel ($done/$total) ${activePath.substringAfterLast('/')}"
                            )
                        }
                    }
                )

                // Update in-memory file lists cleanly without requiring a full rescan
                fun applyDestUpdates(isRight: Boolean) {
                    val map = if (isRight) secondaryFilesByPath else localFilesByPath
                    for (f in res.copiedFiles) {
                        map[f.relativePath] = f
                    }
                    val sorted = map.values.sortedBy { it.relativePath }
                    val bytes = sorted.sumOf { it.size }
                    if (isRight) {
                        secondaryFiles = sorted
                        val ver = secondaryVersionGen.incrementAndGet()
                        _uiState.update {
                            it.copy(
                                secondaryScannedCount = sorted.size,
                                secondaryScannedTotalBytes = bytes,
                                secondaryFilesVersion = ver
                            )
                        }
                    } else {
                        localFiles = sorted
                        localTotalBytes.set(bytes)
                        val ver = localVersionGen.incrementAndGet()
                        _uiState.update {
                            it.copy(
                                scannedCount = sorted.size,
                                scannedTotalBytes = bytes,
                                localFilesVersion = ver,
                                localFolders = DiffAndTreeEngine.buildFolderSummaries(sorted)
                            )
                        }
                    }
                }

                fun applySrcDeletes(isRight: Boolean) {
                    if (res.deletedSourcePaths.isEmpty()) return
                    val map = if (isRight) secondaryFilesByPath else localFilesByPath
                    for (p in res.deletedSourcePaths) {
                        map.remove(p)
                    }
                    val sorted = map.values.sortedBy { it.relativePath }
                    val bytes = sorted.sumOf { it.size }
                    if (isRight) {
                        secondaryFiles = sorted
                        val ver = secondaryVersionGen.incrementAndGet()
                        _uiState.update {
                            it.copy(
                                secondaryScannedCount = sorted.size,
                                secondaryScannedTotalBytes = bytes,
                                secondaryFilesVersion = ver
                            )
                        }
                    } else {
                        localFiles = sorted
                        localTotalBytes.set(bytes)
                        val ver = localVersionGen.incrementAndGet()
                        _uiState.update {
                            it.copy(
                                scannedCount = sorted.size,
                                scannedTotalBytes = bytes,
                                localFilesVersion = ver,
                                localFolders = DiffAndTreeEngine.buildFolderSummaries(sorted)
                            )
                        }
                    }
                }

                applyDestUpdates(destSide == "right")
                if (sameTree) {
                    applyDestUpdates(srcSide == "right")
                }
                if (res.deletedSourcePaths.isNotEmpty()) {
                    applySrcDeletes(srcSide == "right")
                    if (sameTree) {
                        applySrcDeletes(destSide == "right")
                    }
                }

                val summaryMsg = buildString {
                    append(
                        when {
                            zipSourcePath != null -> "ZIP展開完了(直接書込): "
                            effectiveMove -> "ローカル移動完了(直接書込): "
                            else -> "ローカルコピー完了(直接書込): "
                        }
                    )
                    append("${res.copiedFiles.size}件")
                    if (res.skippedCount > 0) append(" / スキップ ${res.skippedCount}件")
                    if (res.failedMessages.isNotEmpty()) append(" / 失敗 ${res.failedMessages.size}件")
                }
                appendLog(
                    if (res.failedMessages.isEmpty()) LogLevel.SUCCESS else LogLevel.WARN,
                    "sync",
                    summaryMsg,
                    res.failedMessages.take(3).joinToString("; ").takeIf { it.isNotEmpty() }
                )
                _uiState.update {
                    it.copy(
                        localOpActive = false,
                        localOpMessage = summaryMsg,
                        folderError = if (res.failedMessages.isNotEmpty()) res.failedMessages.first() else null
                    )
                }
            } catch (t: Throwable) {
                val err = t.message ?: t.javaClass.simpleName
                appendLog(LogLevel.ERROR, "sync", "ローカル直接操作エラー: $err")
                _uiState.update {
                    it.copy(
                        localOpActive = false,
                        localOpMessage = "",
                        folderError = "ローカルファイル操作エラー: $err"
                    )
                }
            }
        }

        return JSONObject().apply {
            put("ok", true)
            put("started", true)
        }.toString()
    }

    fun listLocalStorageRootsJson(): String {
        return try {
            StorageVolumeBrowser.rootsToJsonString(appContext)
        } catch (t: Throwable) {
            JSONObject().apply {
                put("ok", false)
                put("hasAllFilesAccess", StorageSafEngine.hasAllFilesAccess(appContext))
                put("error", t.message ?: t.javaClass.simpleName)
                put("roots", JSONArray())
            }.toString()
        }
    }

    fun listLocalStorageChildrenJson(rootId: String, relativePath: String): String {
        return try {
            val folders = StorageVolumeBrowser.listChildFolders(appContext, rootId, relativePath)
            JSONObject().apply {
                put("ok", true)
                put("rootId", rootId)
                put("relativePath", relativePath)
                put("folders", JSONArray().apply {
                    for (f in folders) put(f.toJson())
                })
            }.toString()
        } catch (t: Throwable) {
            JSONObject().apply {
                put("ok", false)
                put("rootId", rootId)
                put("relativePath", relativePath)
                put("error", t.message ?: t.javaClass.simpleName)
                put("folders", JSONArray())
            }.toString()
        }
    }

    fun createLocalStorageDirJson(rootId: String, parentPath: String, name: String): String {
        return try {
            val createdRel = StorageVolumeBrowser.createFolder(appContext, rootId, parentPath, name)
            JSONObject().apply {
                put("ok", true)
                put("rootId", rootId)
                put("relativePath", createdRel)
            }.toString()
        } catch (t: Throwable) {
            JSONObject().apply {
                put("ok", false)
                put("rootId", rootId)
                put("error", t.message ?: t.javaClass.simpleName)
            }.toString()
        }
    }

    fun requestRemoteStorageRoots(requestId: String) {
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) {
            onRuleTreeEvent?.invoke(JSONObject().apply {
                put("type", "sync:list-storage-roots-ack")
                put("requestId", requestId)
                put("ok", false)
                put("error", "相手端末と接続されていません")
                put("roots", JSONArray())
            }.toString())
            return
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:list-storage-roots")
            put("requestId", requestId)
        })
    }

    fun requestRemoteStorageChildren(requestId: String, rootId: String, relativePath: String) {
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) {
            onRuleTreeEvent?.invoke(JSONObject().apply {
                put("type", "sync:list-storage-children-ack")
                put("requestId", requestId)
                put("ok", false)
                put("rootId", rootId)
                put("relativePath", relativePath)
                put("error", "相手端末と接続されていません")
                put("folders", JSONArray())
            }.toString())
            return
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:list-storage-children")
            put("requestId", requestId)
            put("rootId", rootId)
            put("relativePath", relativePath)
        })
    }

    fun requestRemoteCreateStorageDir(requestId: String, rootId: String, parentPath: String, name: String) {
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) {
            onRuleTreeEvent?.invoke(JSONObject().apply {
                put("type", "sync:create-storage-dir-ack")
                put("requestId", requestId)
                put("ok", false)
                put("rootId", rootId)
                put("error", "相手端末と接続されていません")
            }.toString())
            return
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:create-storage-dir")
            put("requestId", requestId)
            put("rootId", rootId)
            put("parentPath", parentPath)
            put("name", name)
        })
    }

    fun openLocalStorageRootPath(rootId: String, relativePath: String): Boolean {
        val cleanRoot = rootId.trim().ifEmpty { "primary" }
        val cleanRel = StorageVolumeBrowser.sanitizeRelativePath(relativePath)
        val dir = StorageVolumeBrowser.resolveRootDirectory(appContext, cleanRoot) ?: return false
        val target = if (cleanRel.isEmpty()) dir else java.io.File(dir, cleanRel)
        if (!target.exists() && !target.mkdirs()) return false
        val docId = "$cleanRoot:$cleanRel"
        val syntheticUri = DocumentsContract.buildTreeDocumentUri(
            "com.android.externalstorage.documents",
            docId
        )
        selectFolderUri(syntheticUri, existingProfileId = null)
        return true
    }

    fun requestRemoteStorageSwitch(rootId: String, relativePath: String) {
        val state = _uiState.value
        if (state.sessionId == null || state.partnerPeer == null) return
        sendControlJson(JSONObject().apply {
            put("type", "sync:switch-storage-root")
            put("rootId", rootId.trim().ifEmpty { "primary" })
            put("relativePath", StorageVolumeBrowser.sanitizeRelativePath(relativePath))
        })
    }

    fun loadConfigFileJson(): String = persistence.loadAppConfigFileJson()

    fun saveConfigFileJson(json: String): Boolean {
        val ok = persistence.saveAppConfigFileJson(json)
        if (ok) {
            val path = persistence.getAppConfigFilePath()
            _uiState.update { it.copy(configFilePath = path) }
        }
        return ok
    }

    fun toWebStateSnapshotJson(state: SyncUiState = _uiState.value): String {
        val persistedUris = getPersistedTreeUriSet(state.role, refresh = false)
        val lanes = if (state.role == DeviceRole.RECEIVER && remoteLaneSnapshots.isNotEmpty()) {
            remoteLaneSnapshots
        } else {
            state.laneSnapshots
        }
        val activeLaneCount = lanes.count { it.open }.let { if (it > 0) it else laneManager.openLaneCount() }
        val transportQueued = lanes.sumOf { it.queueBytes }
        val totalReadBytes = txPipeline?.getTotalReadBytes() ?: if (state.role == DeviceRole.SENDER) state.transferredBytes else 0L
        val totalWrittenBytes = rxPipeline?.getTotalWrittenBytes() ?: if (state.role == DeviceRole.RECEIVER) state.transferredBytes else 0L

        val root = JSONObject()
        // Treat active P2P LAN node as connected so Web UI controls remain active without relay server
        root.put("wsConnected", state.p2pActive || state.wsConnected)
        root.put("p2pConnected", state.transportMode == PeerTransport.P2P_LAN || state.p2pActive)
        root.put("p2pActive", state.p2pActive)
        root.put("relayEnabled", state.relayEnabled)
        root.put("role", state.role.wireValue)
        root.put("deviceName", state.deviceName)

        if (state.sessionId != null && state.partnerPeer != null) {
            val selfWeb = buildSelfPeerInfo(
                state.transportMode ?: PeerTransport.P2P_LAN,
                p2pNode.getLocalIpv4Address(),
                p2pNode.listeningPort
            ).toWebJson().apply { put("id", "self") }
            val partnerWeb = state.partnerPeer.toWebJson()
            root.put("pairSession", JSONObject().apply {
                put("sessionId", state.sessionId)
                put("selfId", "self")
                put("peers", JSONArray().apply {
                    put(selfWeb)
                    put(partnerWeb)
                })
            })
        } else {
            root.put("pairSession", JSONObject.NULL)
        }

        root.put("discoveredPeers", JSONArray().apply {
            for (p in state.discoveredPeers) put(p.toWebJson())
        })
        root.put("coupledDevices", JSONArray().apply {
            for (c in state.coupledDevices) put(c.toWebJson())
        })
        root.put("incomingRequests", JSONArray().apply {
            if (state.incomingRequestId != null && state.incomingFromPeer != null) {
                put(JSONObject().apply {
                    put("requestId", state.incomingRequestId)
                    put("fromPeer", state.incomingFromPeer.toWebJson())
                })
            }
        })
        if (state.outgoingRequestId != null && state.outgoingTargetPeer != null) {
            root.put("outgoingRequest", JSONObject().apply {
                put("requestId", state.outgoingRequestId)
                put("targetPeer", state.outgoingTargetPeer.toWebJson())
            })
        } else {
            root.put("outgoingRequest", JSONObject.NULL)
        }
        root.put("pairError", state.pairError ?: JSONObject.NULL)

        root.put("activeFolderName", state.folderName)
        root.put("activeStorageMode", if (state.folderName.isNotEmpty()) "fsa" else JSONObject.NULL)
        root.put("activeProfileId", state.activeProfileId ?: JSONObject.NULL)
        root.put("activeFileCount", state.scannedCount)
        root.put("activeTotalBytes", state.scannedTotalBytes)
        root.put("isScanning", state.isScanning)
        if (state.isScanning) {
            root.put("localScanProgress", JSONObject().apply {
                put("current", state.scannedCount)
                state.scanTotalEstimate?.let { put("total", it) }
            })
        } else {
            root.put("localScanProgress", JSONObject.NULL)
        }
        root.put("folderError", state.folderError ?: JSONObject.NULL)
        root.put("autoSyncSuppressed", state.autoSyncSuppressed)
        root.put("localFilesVersion", state.localFilesVersion)
        root.put("remoteFilesVersion", state.remoteFilesVersion)

        root.put("remoteRole", state.partnerPeer?.role?.wireValue ?: JSONObject.NULL)
        root.put("remoteDeviceName", state.partnerPeer?.deviceName ?: "")
        root.put("remoteFolderName", state.remoteFolderName)
        root.put("remoteSavedFolders", JSONArray(state.remoteSavedFolders))
        root.put("remotePhase", state.remotePhase?.toWebJson() ?: JSONObject.NULL)
        root.put("localActivePaths", JSONArray(state.localActivePaths))
        root.put("remoteActivePaths", JSONArray(state.remoteActivePaths))

        root.put("savedProfiles", JSONArray().apply {
            for (p in state.savedProfiles) {
                val expectedSet = if (p.role == DeviceRole.SENDER) cachedPersistedReadUris else cachedPersistedWriteUris
                val permitted = state.hasAllFilesAccess || expectedSet.contains(p.treeUriString) || persistedUris.contains(p.treeUriString)
                put(p.toWebJson(permissionGranted = permitted))
            }
        })
        root.put(
            "pendingRestoreProfile",
            state.pendingRestoreProfile?.toWebJson(permissionGranted = false) ?: JSONObject.NULL
        )
        root.put("syncHistory", JSONArray().apply {
            for (r in state.syncHistory) put(r.toWebJson())
        })
        root.put("diagnosticLogs", JSONArray().apply {
            for (l in state.logs) put(l.toWebJson())
        })
        root.put(
            "diffSummary",
            state.diffSummary?.toWebJson(maxItems = if (state.isBusy) 150 else 800) ?: JSONObject.NULL
        )

        val curPct = if (state.totalBytesToCopy > 0L) {
            ((state.transferredBytes * 100L) / state.totalBytesToCopy).toInt().coerceIn(0, 100)
        } else 0
        root.put("progress", JSONObject().apply {
            put("active", state.isBusy || state.isScanning)
            put("phase", state.progressPhase)
            put("totalFilesToCopy", state.totalFilesToCopy)
            put("candidateFiles", state.candidateFiles)
            put("completedFiles", state.completedFiles)
            put("failedFiles", state.failedFiles)
            put("skippedFiles", state.skippedFiles)
            put("hashMismatchRetryCount", state.hashMismatchRetryCount)
            put("totalBytesToCopy", state.totalBytesToCopy)
            put("transferredBytes", state.transferredBytes)
            put("currentFilePath", state.activeFilePath)
            put("currentFileProgress", curPct)
            put("speedBytesPerSec", state.speedBps)
            put("startedAt", state.transferStartedAtMs)
            put("message", state.phase)
            put("activePaths", JSONArray(state.localActivePaths))
            put("bufferMetrics", JSONObject().apply {
                put("transportMode", if (state.transportMode == PeerTransport.RELAY) "ws" else "p2p")
                put("activeConnections", activeLaneCount)
                put("targetConnections", DataLaneManager.LANE_COUNT)
                put("sendChunkBytes", SenderReadPipeline.CHUNK_SIZE_BYTES)
                put("sendWindowBytes", state.readQueueBytes + transportQueued)
                put("receiveBufferBytes", state.bufferCapacityBytes)
                put("readBufferCapacityBytes", SenderReadPipeline.MAX_QUEUED_READ_BYTES)
                put("readBufferUsedBytes", state.readQueueBytes)
                put("readBytesPerSec", state.readSpeedBps)
                put("transportBufferCapacityBytes", DataLaneManager.LANE_COUNT * DataLaneManager.HIGH_WATER_PER_LANE)
                put("transportBufferUsedBytes", transportQueued)
                put("transportBytesPerSec", state.speedBps)
                put("writeBufferCapacityBytes", state.bufferCapacityBytes)
                put("writeBufferUsedBytes", state.bufferUsedBytes)
                put("writeBytesPerSec", state.writeSpeedBps)
                put("writePaused", state.writePaused)
                put("totalReadBytes", totalReadBytes)
                put("totalWrittenBytes", totalWrittenBytes)
                put("lastHeartbeatAt", System.currentTimeMillis())
                put("lanes", JSONArray().apply {
                    for (i in 0 until DataLaneManager.LANE_COUNT) {
                        val l = lanes.find { it.laneIndex == i }
                        put(JSONObject().apply {
                            put("lane", i)
                            put("open", l?.open == true)
                            put("queuedBytes", l?.queueBytes ?: 0L)
                            put("bufferedAmount", 0L)
                            put("capacityBytes", l?.capacityBytes ?: DataLaneManager.HIGH_WATER_PER_LANE)
                            put("bytesPerSec", if (state.writePaused) 0L else (l?.bytesPerSec ?: 0L))
                            put("totalSentBytes", l?.totalSentBytes ?: 0L)
                            put("congested", l?.congested == true)
                        })
                    }
                })
            })
        })

        root.put("statsHistory", JSONArray().apply {
            for (pt in state.transferStats) put(pt.toWebJson())
        })
        root.put("options", state.options.toWebJson())
        root.put("stagingStatus", JSONObject().apply {
            put("isExternalSdDest", state.isExternalSdDest)
            put("active", state.stagingActive)
            put("phase", state.stagingPhase)
            put("totalFiles", state.stagingTotalFiles)
            put("committedFiles", state.stagingCommittedFiles)
            put("verifiedFiles", state.stagingVerifiedFiles)
            put("failedFiles", state.stagingFailedFiles)
            put("pendingFiles", state.stagingPendingFiles)
            put("usedBytes", state.stagingUsedBytes)
            put("quotaBytes", state.stagingQuotaBytes)
            put("internalFreeBytes", state.internalFreeBytes)
            put("commitSpeedBps", state.stagingCommitSpeedBps)
            put("activePath", state.stagingActivePath)
        })
        root.put("copyResultModal", state.copyResult?.toWebJson() ?: JSONObject.NULL)
        root.put("startupPermRecord", state.startupPermRecord?.toWebJson() ?: JSONObject.NULL)
        root.put("startupPermDialogNeeded", state.startupPermDialogNeeded)
        root.put("senderDuplicateGroups", JSONArray().apply {
            for (g in state.senderDuplicateGroups) put(g.toWebJson())
        })
        root.put("receiverDuplicateGroups", JSONArray().apply {
            for (g in state.receiverDuplicateGroups) put(g.toWebJson())
        })
        root.put("localDedupeState", JSONObject().apply {
            put("scanning", state.localDedupeScanning)
            put("deleting", state.localDedupeDeleting)
            put("progressMessage", state.localDedupeProgress)
            put("clusters", try { JSONArray(state.localDedupeClustersJson) } catch (_: Throwable) { JSONArray() })
            put("lastReport", state.localDedupeLastReportJson?.let {
                try { JSONObject(it) } catch (_: Throwable) { JSONObject.NULL }
            } ?: JSONObject.NULL)
            put("revision", state.localDedupeRevision)
            put("cacheCount", state.localHashCacheCount)
        })
        root.put("secondaryLocalFolder", JSONObject().apply {
            put("folderName", state.secondaryFolderName)
            put("profileId", state.secondaryProfileId ?: JSONObject.NULL)
            put("fileCount", state.secondaryScannedCount)
            put("totalBytes", state.secondaryScannedTotalBytes)
            put("isScanning", state.secondaryScanning)
            put("filesVersion", state.secondaryFilesVersion)
        })
        root.put("localEmptyDirs", JSONArray(state.localEmptyDirs))
        root.put("secondaryEmptyDirs", JSONArray(state.secondaryEmptyDirs))
        root.put("remoteEmptyDirs", JSONArray(state.remoteEmptyDirs))
        root.put("localOpStatus", JSONObject().apply {
            put("active", state.localOpActive)
            put("message", state.localOpMessage)
            put("done", state.localOpDone)
            put("total", state.localOpTotal)
        })
        root.put("configFilePath", state.configFilePath)
        return root.toString()
    }

    fun trimMemoryCaches(aggressive: Boolean = false) {
        directPool.trimIdle(if (aggressive) 0L else 8L * 1024L * 1024L)
        if (aggressive) {
            safEngine?.clearCaches()
            secondarySafEngine?.clearCaches()
        }
    }

    fun destroy() {
        scanGeneration.incrementAndGet()
        secondaryScanGen.incrementAndGet()
        localOpCancelled.set(true)
        localOpJob?.cancel()
        duplicateScanJob?.cancel()
        manualDedupeJob?.cancel()
        p2pNode.shutdown()
        synchronized(pipelineLock) {
            try { txPipeline?.shutdown() } catch (_: Throwable) {}
            try { rxPipeline?.shutdown() } catch (_: Throwable) {}
        }
        try { stagingManager.shutdown() } catch (_: Throwable) {}
        laneManager.disconnect()
        p2pControlWs?.close(1000, "destroy")
        controlWs?.close(1000, "destroy")
        scanExecutor.shutdownNow()
        try { flushPendingHashCacheSync() } catch (_: Throwable) {}
        try { persistence.saveDiagnosticLogs(_uiState.value.logs) } catch (_: Throwable) {}
        logPersistExecutor.shutdown()
        directPool.clear()
        try { hashCacheDb.close() } catch (_: Throwable) {}
        SyncForegroundService.stop(appContext)
    }

    private fun scheduleHashCacheFlush() {
        if (!hashCacheFlushScheduled.compareAndSet(false, true)) return
        scope.launch {
            try {
                delay(60L)
                flushPendingHashCacheSync()
            } catch (_: Throwable) {
            } finally {
                hashCacheFlushScheduled.set(false)
                val hasMore = synchronized(hashCacheQueueLock) {
                    pendingHashUpserts.values.any { it.isNotEmpty() } ||
                        pendingHashDeletes.values.any { it.isNotEmpty() }
                }
                if (hasMore) {
                    scheduleHashCacheFlush()
                }
            }
        }
    }

    private fun flushPendingHashCacheSync() {
        while (true) {
            var deleteBatch: Pair<Pair<DeviceRole, String>, List<String>>? = null
            var upsertBatch: Pair<PendingHashUpsertKey, List<HashCacheEntryInput>>? = null
            synchronized(hashCacheQueueLock) {
                val delIter = pendingHashDeletes.entries.iterator()
                while (delIter.hasNext()) {
                    val (key, set) = delIter.next()
                    if (set.isEmpty()) {
                        delIter.remove()
                        continue
                    }
                    val list = set.take(1000)
                    for (p in list) set.remove(p)
                    if (set.isEmpty()) delIter.remove()
                    deleteBatch = key to list
                    break
                }
                if (deleteBatch == null) {
                    val upIter = pendingHashUpserts.entries.iterator()
                    while (upIter.hasNext()) {
                        val (key, map) = upIter.next()
                        if (map.isEmpty()) {
                            upIter.remove()
                            continue
                        }
                        val list = ArrayList<HashCacheEntryInput>(map.size.coerceAtMost(1000))
                        val mapIter = map.entries.iterator()
                        while (mapIter.hasNext() && list.size < 1000) {
                            list.add(mapIter.next().value)
                            mapIter.remove()
                        }
                        if (map.isEmpty()) upIter.remove()
                        upsertBatch = key to list
                        break
                    }
                }
            }
            if (deleteBatch == null && upsertBatch == null) break
            deleteBatch?.let { (key, paths) ->
                try {
                    hashCacheDb.deleteEntries(key.first, key.second, paths)
                } catch (_: Throwable) {
                }
            }
            upsertBatch?.let { (key, entries) ->
                try {
                    hashCacheDb.upsertEntries(key.role, key.rootFolder, key.rootFolderName, entries)
                } catch (_: Throwable) {
                }
            }
        }
    }

    private fun persistHashCacheEntriesAsync(
        role: DeviceRole,
        rootFolder: String?,
        rootFolderName: String,
        entries: List<HashCacheEntryInput>
    ) {
        if (rootFolder.isNullOrEmpty() || entries.isEmpty()) return
        synchronized(hashCacheQueueLock) {
            val key = PendingHashUpsertKey(role, rootFolder, rootFolderName)
            val map = pendingHashUpserts.getOrPut(key) { LinkedHashMap() }
            for (e in entries) {
                if (e.relativePath.isNotEmpty() && e.sha256.isNotEmpty()) {
                    map[e.relativePath] = e
                }
            }
            pendingHashDeletes[role to rootFolder]?.let { delSet ->
                for (e in entries) delSet.remove(e.relativePath)
            }
        }
        scheduleHashCacheFlush()
    }

    private fun deleteHashCacheEntriesAsync(
        role: DeviceRole,
        rootFolder: String?,
        relativePaths: List<String>
    ) {
        if (rootFolder.isNullOrEmpty() || relativePaths.isEmpty()) return
        synchronized(hashCacheQueueLock) {
            val pairKey = role to rootFolder
            val set = pendingHashDeletes.getOrPut(pairKey) { LinkedHashSet() }
            for (p in relativePaths) {
                if (p.isNotEmpty()) set.add(p)
            }
            for ((k, map) in pendingHashUpserts) {
                if (k.role == role && k.rootFolder == rootFolder) {
                    for (p in relativePaths) map.remove(p)
                }
            }
        }
        scheduleHashCacheFlush()
    }
}
