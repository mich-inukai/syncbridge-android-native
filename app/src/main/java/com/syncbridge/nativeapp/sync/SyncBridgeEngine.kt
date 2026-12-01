package com.syncbridge.nativeapp.sync

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.PowerManager
import android.provider.Settings
import com.syncbridge.nativeapp.pipeline.DataLaneManager
import com.syncbridge.nativeapp.pipeline.DirectBufferPool
import com.syncbridge.nativeapp.pipeline.LaneStatusSnapshot
import com.syncbridge.nativeapp.pipeline.ReceiverWritePipeline
import com.syncbridge.nativeapp.pipeline.SenderReadPipeline
import com.syncbridge.nativeapp.pipeline.StorageSafEngine
import com.syncbridge.nativeapp.protocol.CopyResultSummary
import com.syncbridge.nativeapp.protocol.CoupledDeviceEntry
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.DiagnosticLogEntry
import com.syncbridge.nativeapp.protocol.DiffItem
import com.syncbridge.nativeapp.protocol.DiffStatus
import com.syncbridge.nativeapp.protocol.DiffSummary
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.FolderSummaryNode
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.protocol.ManifestEntry
import com.syncbridge.nativeapp.protocol.PeerInfo
import com.syncbridge.nativeapp.protocol.SavedFolderProfile
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncRecord
import com.syncbridge.nativeapp.protocol.SyncScope
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import org.json.JSONArray
import org.json.JSONObject
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

data class SyncUiState(
    val serverUrl: String = "",
    val deviceName: String = "",
    val role: DeviceRole = DeviceRole.RECEIVER,
    val wsConnected: Boolean = false,
    val sessionId: String? = null,
    val partnerPeer: PeerInfo? = null,
    val discoveredPeers: List<PeerInfo> = emptyList(),
    val incomingRequestId: String? = null,
    val incomingFromPeer: PeerInfo? = null,
    val outgoingTargetName: String? = null,
    val pairError: String? = null,
    val folderName: String = "",
    val remoteFolderName: String = "",
    val scannedCount: Int = 0,
    val scannedTotalBytes: Long = 0L,
    val isScanning: Boolean = false,
    val scanDone: Boolean = false,
    val isBusy: Boolean = false,
    val phase: String = "待機中",
    val activeFilePath: String = "",
    val totalFilesToCopy: Int = 0,
    val completedFiles: Int = 0,
    val skippedFiles: Int = 0,
    val failedFiles: Int = 0,
    val transferredBytes: Long = 0L,
    val totalBytesToCopy: Long = 0L,
    val speedBps: Long = 0L,
    val writeSpeedBps: Long = 0L,
    val readQueueBytes: Long = 0L,
    val writePaused: Boolean = false,
    val bufferUsedBytes: Long = 0L,
    val bufferCapacityBytes: Long = 80L * 1024L * 1024L,
    val laneSnapshots: List<LaneStatusSnapshot> = emptyList(),
    val options: SyncOptions = SyncOptions(),
    val diffSummary: DiffSummary? = null,
    val localFolders: List<FolderSummaryNode> = emptyList(),
    val remoteFolders: List<FolderSummaryNode> = emptyList(),
    val selectedFolderPaths: Set<String> = emptySet(),
    val savedProfiles: List<SavedFolderProfile> = emptyList(),
    val coupledDevices: List<CoupledDeviceEntry> = emptyList(),
    val syncHistory: List<SyncRecord> = emptyList(),
    val copyResult: CopyResultSummary? = null,
    val batteryOptimizationIgnored: Boolean = false,
    val logs: List<DiagnosticLogEntry> = emptyList()
)

/**
 * Full SyncBridge Android Native Engine:
 * - Implements full /ws & 4x /ws-data protocol parity with the SyncBridge Web client.
 * - Uses DocumentsContract.query + ParcelFileDescriptor + FileChannel + ByteBuffer.allocateDirect().
 * - Enforces single-thread storage I/O and 4-thread parallel data lanes.
 * - Persists saved SAF profiles, coupled pairs, options, and sync history locally.
 */
class SyncBridgeEngine(private val appContext: Context) {
    private val persistence = LocalPersistence(appContext)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val scanExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-SafScanner").apply { isDaemon = true }
    }

    private val httpClient = OkHttpClient.Builder()
        .pingInterval(15, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.MILLISECONDS)
        .build()

    private val directPool = DirectBufferPool(maxPooledBytes = 96L * 1024L * 1024L)
    private val deviceId = persistence.getDeviceId()
    private val tabId = UUID.randomUUID().toString()

    private var controlWs: WebSocket? = null
    private var safEngine: StorageSafEngine? = null
    private var rxPipeline: ReceiverWritePipeline? = null
    private var txPipeline: SenderReadPipeline? = null

    private val laneManager = DataLaneManager(
        httpClient = httpClient,
        onInboundFrame = { _, frame -> rxPipeline?.ingestFrame(frame) },
        onLog = { msg -> appendLog(LogLevel.WARN, "ws", msg) }
    )

    // Pure in-memory file & manifest state (zero post-write UI storage I/O)
    @Volatile
    private var localFiles: MutableList<FileEntryMeta> = ArrayList()
    private val localFilesByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val destManifest = ConcurrentHashMap<String, ManifestEntry>()
    private val pendingWritten = ConcurrentHashMap<String, ManifestEntry>()
    private val remoteFilesByPath = ConcurrentHashMap<String, FileEntryMeta>()
    private val remoteManifest = ConcurrentHashMap<String, ManifestEntry>()
    private val computedSourceHashes = ConcurrentHashMap<String, String>()
    private val ackedPaths = ConcurrentHashMap.newKeySet<String>()
    private val destIndexWaiters = ConcurrentHashMap<String, CompletableFuture<Unit>>()
    private val verifyWaiters = ConcurrentHashMap<String, CompletableFuture<Pair<List<String>, Int>>>()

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
    private var activePlan: DiffSummary? = null
    @Volatile
    private var transferStartedAt = 0L
    @Volatile
    private var readStartLogged = false
    @Volatile
    private var writeStartLogged = false

    private val _uiState = MutableStateFlow(
        SyncUiState(
            serverUrl = persistence.getServerUrl(),
            deviceName = persistence.getDeviceName(),
            role = persistence.getRole(),
            options = persistence.getSyncOptions(),
            savedProfiles = persistence.loadProfiles(),
            coupledDevices = persistence.loadCoupledDevices(),
            syncHistory = persistence.loadHistory(),
            batteryOptimizationIgnored = checkBatteryOptimizationIgnored()
        )
    )
    val uiState: StateFlow<SyncUiState> = _uiState.asStateFlow()

    init {
        scope.launch {
            while (true) {
                delay(500L)
                if (_uiState.value.sessionId != null) {
                    _uiState.update { it.copy(laneSnapshots = laneManager.getSnapshots()) }
                }
            }
        }
    }

    fun checkBatteryOptimizationIgnored(): Boolean {
        val pm = appContext.getSystemService(Context.POWER_SERVICE) as PowerManager
        return pm.isIgnoringBatteryOptimizations(appContext.packageName)
    }

    fun refreshBatteryStatus() {
        _uiState.update { it.copy(batteryOptimizationIgnored = checkBatteryOptimizationIgnored()) }
    }

    fun createBatteryExemptionIntent(): Intent =
        Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS).apply {
            data = Uri.parse("package:${appContext.packageName}")
            addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
        }

    fun appendLog(level: LogLevel, category: String, message: String, detail: String? = null) {
        val entry = DiagnosticLogEntry(
            id = UUID.randomUUID().toString(),
            timestamp = System.currentTimeMillis(),
            level = level,
            category = category,
            message = message,
            detail = detail
        )
        _uiState.update { state ->
            state.copy(logs = (listOf(entry) + state.logs).take(120))
        }
    }

    fun clearLogs() {
        _uiState.update { it.copy(logs = emptyList()) }
    }

    fun clearHistory() {
        persistence.saveHistory(emptyList())
        _uiState.update { it.copy(syncHistory = emptyList()) }
    }

    fun dismissCopyResult() {
        _uiState.update { it.copy(copyResult = null) }
    }

    fun updateOptions(next: SyncOptions) {
        persistence.saveSyncOptions(next)
        _uiState.update { it.copy(options = next) }
    }

    fun toggleFolderSelection(path: String) {
        if (path.isEmpty()) return
        _uiState.update { state ->
            val next = state.selectedFolderPaths.toMutableSet()
            if (!next.add(path)) {
                next.remove(path)
            }
            state.copy(selectedFolderPaths = DiffAndTreeEngine.normalizeSelectedFolders(next.toList()).toSet())
        }
    }

    fun clearFolderSelection() {
        _uiState.update { it.copy(selectedFolderPaths = emptySet()) }
    }

    private fun toWsBase(httpUrl: String): String {
        val trimmed = httpUrl.trim().trimEnd('/')
        return when {
            trimmed.startsWith("https://") -> "wss://" + trimmed.removePrefix("https://")
            trimmed.startsWith("http://") -> "ws://" + trimmed.removePrefix("http://")
            else -> trimmed
        }
    }

    fun updateConfig(serverUrl: String, deviceName: String, role: DeviceRole) {
        val cleanName = deviceName.trim().ifEmpty { "Android-Native" }.take(40)
        persistence.saveServerUrl(serverUrl.trim())
        persistence.saveDeviceName(cleanName)
        persistence.saveRole(role)
        _uiState.update {
            it.copy(serverUrl = serverUrl.trim(), deviceName = cleanName, role = role)
        }
        sendPeerUpdate()
    }

    fun swapRoles() {
        val nextRole = _uiState.value.role.toggled()
        persistence.saveRole(nextRole)
        _uiState.update { it.copy(role = nextRole, diffSummary = null) }
        sendPeerUpdate()
        appendLog(LogLevel.INFO, "sync", "役割を ${nextRole.wireValue} へ切り替えました")
    }

    fun connect() {
        controlWs?.close(1000, "reconnect")
        val wsUrl = "${toWsBase(_uiState.value.serverUrl)}/ws"
        appendLog(LogLevel.INFO, "ws", "サーバーへ接続中: $wsUrl")
        val req = Request.Builder().url(wsUrl).build()
        controlWs = httpClient.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
                _uiState.update { it.copy(wsConnected = true, pairError = null) }
                appendLog(LogLevel.SUCCESS, "ws", "制御チャネル (/ws) に接続しました")
                sendAnnounce()
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                handleControlJson(text)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                _uiState.update { it.copy(wsConnected = false) }
                webSocket.close(1000, null)
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                _uiState.update { it.copy(wsConnected = false) }
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                _uiState.update { it.copy(wsConnected = false) }
                appendLog(LogLevel.WARN, "ws", "WebSocket切断: ${t.message ?: "unknown"}")
            }
        })
    }

    fun refreshDiscovery() {
        sendControlJson(JSONObject().put("type", "discovery:refresh"))
    }

    fun restoreProfile(profile: SavedFolderProfile) {
        try {
            val uri = Uri.parse(profile.treeUriString)
            selectFolderUri(uri)
        } catch (t: Throwable) {
            appendLog(LogLevel.ERROR, "scan", "保存済みフォルダを開けません: ${t.message}")
        }
    }

    fun deleteProfile(id: String) {
        val updated = _uiState.value.savedProfiles.filterNot { it.id == id }
        persistence.saveProfiles(updated)
        _uiState.update { it.copy(savedProfiles = updated) }
    }

    fun removeCoupledDevice(selfName: String, partnerName: String) {
        val updated = _uiState.value.coupledDevices.filterNot {
            it.selfDeviceName == selfName && it.partnerDeviceName == partnerName
        }
        persistence.saveCoupledDevices(updated)
        _uiState.update { it.copy(coupledDevices = updated) }
    }

    fun rescanActiveFolder() {
        val uri = activeTreeUri ?: return
        selectFolderUri(uri)
    }

    fun selectFolderUri(treeUri: Uri) {
        activeTreeUri = treeUri
        val engine = StorageSafEngine(appContext.contentResolver, treeUri)
        safEngine = engine

        rxPipeline?.shutdown()
        txPipeline?.shutdown()

        rxPipeline = ReceiverWritePipeline(
            safEngine = engine,
            bufferPool = directPool,
            onFlowControl = { used, cap, paused ->
                sendControlJson(JSONObject().apply {
                    put("type", "sync:flow-control")
                    put("transferId", currentTransferId)
                    put("usedBytes", used)
                    put("capacityBytes", cap)
                    put("paused", paused)
                })
                _uiState.update {
                    it.copy(bufferUsedBytes = used, bufferCapacityBytes = cap, writePaused = paused)
                }
            },
            onFilesWrittenBatch = { writtenBatch ->
                val ackArr = JSONArray()
                for (item in writtenBatch) {
                    val meta = FileEntryMeta(item.relativePath, item.destSize, item.destLastModified, item.sourceHash)
                    localFilesByPath[item.relativePath] = meta
                    pendingWritten[item.relativePath] = ManifestEntry(
                        relativePath = item.relativePath,
                        sourceSize = item.destSize,
                        sourceLastModified = item.destLastModified,
                        sourceHash = item.sourceHash,
                        destSize = item.destSize,
                        destLastModifiedAtBackup = item.destLastModified,
                        backedUpAt = System.currentTimeMillis()
                    )
                    ackArr.put(JSONObject().apply {
                        put("relativePath", item.relativePath)
                        put("status", "written")
                    })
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
                        put("items", ackArr)
                    })
                }

                val now = System.currentTimeMillis()
                val snapshotFiles = localFilesByPath.values.toList()
                val refreshTree = now - lastTreeUiRefreshAt >= 2500L
                if (refreshTree) lastTreeUiRefreshAt = now

                _uiState.update { state ->
                    state.copy(
                        completedFiles = (state.completedFiles + writtenBatch.size).coerceAtMost(
                            state.totalFilesToCopy.coerceAtLeast(state.completedFiles + writtenBatch.size)
                        ),
                        scannedCount = snapshotFiles.size,
                        localFolders = if (refreshTree) DiffAndTreeEngine.buildFolderSummaries(snapshotFiles) else state.localFolders
                    )
                }
            },
            onProgressBytes = { _, bps, totalWritten, activePath ->
                if (!writeStartLogged && totalWritten > 0L) {
                    writeStartLogged = true
                    appendLog(LogLevel.INFO, "worker", "受信先書き込み開始 (FileChannel + DirectBuffer): $activePath")
                }
                _uiState.update {
                    it.copy(
                        transferredBytes = totalWritten,
                        writeSpeedBps = bps,
                        speedBps = bps,
                        activeFilePath = activePath
                    )
                }
            },
            onError = { path, err -> appendLog(LogLevel.ERROR, "worker", "書込エラー ($path): $err") }
        )

        txPipeline = SenderReadPipeline(
            safEngine = engine,
            bufferPool = directPool,
            laneManager = laneManager,
            onProgress = { delta, bps, readQ, currentFile ->
                if (!readStartLogged && delta > 0L) {
                    readStartLogged = true
                    appendLog(LogLevel.INFO, "worker", "送信元読み取り＆4レーン転送開始: $currentFile")
                }
                _uiState.update {
                    it.copy(
                        transferredBytes = it.transferredBytes + delta,
                        speedBps = bps,
                        readQueueBytes = readQ,
                        activeFilePath = currentFile,
                        phase = "送信中"
                    )
                }
            },
            onHashComputed = { relPath, sha -> computedSourceHashes[relPath] = sha },
            onError = { path, err -> appendLog(LogLevel.ERROR, "worker", "読込エラー ($path): $err") },
            onAllEnqueued = {
                appendLog(LogLevel.INFO, "sync", "全チャンク送信完了 — 書込後 SHA-256 検証を実行します")
                scope.launch { finalizeSenderTransferAfterVerify() }
            }
        )

        _uiState.update {
            it.copy(
                folderName = "走査準備中...",
                isScanning = true,
                scanDone = false,
                phase = "SAF高速走査中...",
                diffSummary = null
            )
        }

        scanExecutor.execute {
            try {
                val folderName = engine.getRootFolderName()
                _uiState.update { it.copy(folderName = folderName) }
                appendLog(LogLevel.INFO, "scan", "SAF高速スキャン開始 (DocumentsContract.query): $folderName")
                val manifest = engine.readManifest()
                destManifest.clear()
                destManifest.putAll(manifest)

                val files = engine.scanAllFiles(skipHidden = _uiState.value.options.skipHiddenFiles) { count, total ->
                    _uiState.update { it.copy(scannedCount = count, scannedTotalBytes = total) }
                }
                localFiles = files.toMutableList()
                localFilesByPath.clear()
                for (f in files) localFilesByPath[f.relativePath] = f
                val totalBytes = files.sumOf { it.size }
                val folders = DiffAndTreeEngine.buildFolderSummaries(files)

                saveOrUpdateProfile(
                    role = _uiState.value.role,
                    folderName = folderName,
                    treeUriString = treeUri.toString(),
                    fileCount = files.size,
                    totalBytes = totalBytes
                )

                _uiState.update {
                    it.copy(
                        isScanning = false,
                        scanDone = true,
                        scannedCount = files.size,
                        scannedTotalBytes = totalBytes,
                        localFolders = folders,
                        phase = "走査完了 (${files.size}件)"
                    )
                }
                appendLog(LogLevel.SUCCESS, "scan", "スキャン完了: $folderName (${files.size}件 / $totalBytes bytes)")
                sendPeerUpdate()
                sendControlJson(JSONObject().apply {
                    put("type", "sync:scan-complete")
                    put("role", _uiState.value.role.wireValue)
                    put("folderName", folderName)
                    put("fileCount", files.size)
                    put("totalBytes", totalBytes)
                })
                sendLocalTree()
                maybeTriggerAutoTransfer()
            } catch (t: Throwable) {
                _uiState.update { it.copy(isScanning = false, phase = "スキャン失敗") }
                appendLog(LogLevel.ERROR, "scan", "スキャンエラー: ${t.message}")
            }
        }
    }

    private fun saveOrUpdateProfile(
        role: DeviceRole,
        folderName: String,
        treeUriString: String,
        fileCount: Int,
        totalBytes: Long
    ) {
        val current = _uiState.value.savedProfiles.toMutableList()
        val idx = current.indexOfFirst { it.role == role && it.treeUriString == treeUriString }
        val entry = SavedFolderProfile(
            id = if (idx >= 0) current[idx].id else UUID.randomUUID().toString(),
            role = role,
            folderName = folderName,
            treeUriString = treeUriString,
            lastSyncAt = System.currentTimeMillis(),
            lastFileCount = fileCount,
            lastTotalBytes = totalBytes
        )
        if (idx >= 0) current[idx] = entry else current.add(0, entry)
        val trimmed = current.take(12)
        persistence.saveProfiles(trimmed)
        _uiState.update { it.copy(savedProfiles = trimmed) }
    }

    private fun recordCoupledDevice(partnerName: String) {
        val selfName = _uiState.value.deviceName.trim()
        if (selfName.isEmpty() || partnerName.isBlank()) return
        val existing = _uiState.value.coupledDevices.toMutableList()
        existing.removeAll { it.selfDeviceName == selfName && it.partnerDeviceName == partnerName }
        existing.add(0, CoupledDeviceEntry(selfName, partnerName, System.currentTimeMillis()))
        val trimmed = existing.take(12)
        persistence.saveCoupledDevices(trimmed)
        _uiState.update { it.copy(coupledDevices = trimmed) }
    }

    fun requestPair(targetPeerId: String) {
        val target = _uiState.value.discoveredPeers.find { it.id == targetPeerId }
        _uiState.update { it.copy(outgoingTargetName = target?.deviceName, pairError = null) }
        sendControlJson(JSONObject().apply {
            put("type", "pair:request")
            put("targetPeerId", targetPeerId)
        })
    }

    fun respondPair(accept: Boolean) {
        val reqId = _uiState.value.incomingRequestId ?: return
        sendControlJson(JSONObject().apply {
            put("type", "pair:respond")
            put("requestId", reqId)
            put("accept", accept)
        })
        _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
    }

    fun leavePair() {
        sendControlJson(JSONObject().put("type", "pair:leave"))
        txPipeline?.cancel()
        rxPipeline?.reset("")
        laneManager.disconnect()
        SyncForegroundService.stop(appContext)
        _uiState.update {
            it.copy(
                sessionId = null,
                partnerPeer = null,
                remoteFolderName = "",
                remoteFolders = emptyList(),
                isBusy = false,
                phase = "待機中"
            )
        }
    }

    fun previewDiff(scopeOverride: SyncScope? = null) {
        scope.launch {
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
            if (!ensureDestIndexReady()) return@launch
            val plan = DiffAndTreeEngine.computeDifferentialPlan(
                sourceFiles = localFiles,
                destFiles = remoteFilesByPath.values.toList(),
                destManifest = remoteManifest,
                options = state.options,
                scope = scopeOverride
            )
            _uiState.update { it.copy(diffSummary = plan, phase = "差分確認完了") }
            appendLog(
                LogLevel.INFO,
                "sync",
                "差分確認: 新規${plan.newCount} / 更新${plan.updatedCount} / スキップ${plan.unchangedCount} / 削除${plan.deletedCount}"
            )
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
            _uiState.update { it.copy(isBusy = true, phase = "受信先インデックス照合中...") }
            if (!ensureDestIndexReady()) {
                _uiState.update { it.copy(isBusy = false, phase = "照合タイムアウト") }
                return@launch
            }
            val plan = DiffAndTreeEngine.computeDifferentialPlan(
                sourceFiles = localFiles,
                destFiles = remoteFilesByPath.values.toList(),
                destManifest = remoteManifest,
                options = _uiState.value.options,
                scope = scopeOverride
            )
            activePlan = plan
            _uiState.update { it.copy(diffSummary = plan) }

            val filesToCopy = plan.items
                .filter { it.status == DiffStatus.NEW || it.status == DiffStatus.UPDATED }
                .map { FileEntryMeta(it.relativePath, it.sourceSize, it.sourceLastModified, it.sourceHash) }
            val deletedPaths = plan.items
                .filter { it.status == DiffStatus.DELETED }
                .map { it.relativePath }

            val transferId = UUID.randomUUID().toString()
            currentTransferId = transferId
            transferStartedAt = System.currentTimeMillis()
            readStartLogged = false
            ackedPaths.clear()
            computedSourceHashes.clear()
            appendLog(LogLevel.INFO, "sync", "差分転送開始: コピー対象 ${filesToCopy.size}件 / スキップ ${plan.unchangedCount}件")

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
                put("skippedFiles", plan.unchangedCount)
                put("totalBytesToCopy", plan.bytesToTransfer)
                put("bytesSaved", plan.bytesSaved)
                put("totalFilesScanned", plan.totalSourceFiles)
            })

            SyncForegroundService.startOrUpdate(appContext, "SAF読込 & 4レーン並列送信中...")
            _uiState.update {
                it.copy(
                    phase = "転送中 (${filesToCopy.size}件)",
                    totalFilesToCopy = filesToCopy.size,
                    completedFiles = 0,
                    skippedFiles = plan.unchangedCount,
                    failedFiles = 0,
                    totalBytesToCopy = plan.bytesToTransfer,
                    transferredBytes = 0L
                )
            }

            if (filesToCopy.isEmpty()) {
                finalizeSenderTransferAfterVerify()
            } else {
                txPipeline?.startSending(transferId, filesToCopy)
            }
        }
    }

    fun cancelSync() {
        autoSyncSuppressed = true
        val tid = currentTransferId
        txPipeline?.cancel()
        rxPipeline?.reset("")
        SyncForegroundService.stop(appContext)
        sendControlJson(JSONObject().apply {
            put("type", "sync:cancel")
            put("transferId", tid)
            put("reason", "ユーザー操作により同期を中止しました")
        })
        _uiState.update { it.copy(isBusy = false, phase = "中止") }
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
        val tid = currentTransferId
        val plan = activePlan
        val copyItems = plan?.items?.filter {
            it.status == DiffStatus.NEW || it.status == DiffStatus.UPDATED
        } ?: emptyList()

        var verifiedCount = 0
        var failedCount = 0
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
            val verifyFuture = CompletableFuture<Pair<List<String>, Int>>()
            verifyWaiters[reqId] = verifyFuture
            _uiState.update { it.copy(phase = "書込後 SHA-256 検証中...") }
            sendControlJson(JSONObject().apply {
                put("type", "sync:verify-written")
                put("transferId", tid)
                put("requestId", reqId)
                put("items", itemsArr)
            })
            try {
                val res = verifyFuture.get(120, TimeUnit.SECONDS)
                verifiedCount = res.first.size
                failedCount = res.second
            } catch (_: Throwable) {
                verifyWaiters.remove(reqId)
                failedCount = copyItems.size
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

        sendControlJson(JSONObject().apply {
            put("type", "sync:complete")
            put("transferId", tid)
            put("unchangedManifestUpdates", unchangedManifest)
        })

        SyncForegroundService.stop(appContext)
        val completedAt = System.currentTimeMillis()
        val state = _uiState.value
        val record = SyncRecord(
            id = tid.ifEmpty { UUID.randomUUID().toString() },
            role = DeviceRole.SENDER,
            folderName = state.folderName,
            peerName = state.partnerPeer?.deviceName ?: "相手端末",
            startedAt = transferStartedAt.takeIf { it > 0L } ?: completedAt,
            completedAt = completedAt,
            totalFilesScanned = plan?.totalSourceFiles ?: state.scannedCount,
            copiedFiles = verifiedCount,
            skippedFiles = plan?.unchangedCount ?: 0,
            deletedFiles = plan?.deletedCount ?: 0,
            bytesTransferred = state.transferredBytes,
            bytesSaved = plan?.bytesSaved ?: 0L,
            status = if (failedCount == 0) "completed" else "error",
            errorMessage = if (failedCount > 0) "${failedCount}件のSHA検証不一致" else null
        )
        appendSyncHistory(record)
        _uiState.update {
            it.copy(
                isBusy = false,
                completedFiles = verifiedCount,
                failedFiles = failedCount,
                phase = if (failedCount == 0) "完了" else "一部再コピーが必要 ($failedCount 件)",
                copyResult = CopyResultSummary(
                    status = if (failedCount == 0) "completed" else "partial_error",
                    folderName = state.folderName,
                    peerName = state.partnerPeer?.deviceName ?: "相手端末",
                    durationMs = completedAt - record.startedAt,
                    totalFilesScanned = record.totalFilesScanned,
                    copiedFiles = verifiedCount,
                    skippedFiles = record.skippedFiles,
                    deletedFiles = record.deletedFiles,
                    failedFiles = failedCount,
                    verifiedFiles = verifiedCount,
                    bytesTransferred = state.transferredBytes,
                    bytesSaved = record.bytesSaved
                )
            )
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

    private fun handleControlJson(raw: String) {
        val obj = try { JSONObject(raw) } catch (_: Throwable) { return }
        when (obj.optString("type")) {
            "discovery:peers" -> {
                val arr = obj.optJSONArray("peers") ?: JSONArray()
                val list = ArrayList<PeerInfo>(arr.length())
                for (i in 0 until arr.length()) {
                    list.add(PeerInfo.fromJson(arr.getJSONObject(i)))
                }
                _uiState.update { it.copy(discoveredPeers = list) }

                // Auto-connect if a coupled partner is online and unpaired
                val state = _uiState.value
                if (state.sessionId == null && state.incomingRequestId == null) {
                    val coupled = state.coupledDevices.filter { it.selfDeviceName == state.deviceName.trim() }
                    for (peer in list) {
                        if (!peer.busy && coupled.any { it.partnerDeviceName == peer.deviceName.trim() }) {
                            sendControlJson(JSONObject().apply {
                                put("type", "pair:auto-connect")
                                put("targetPeerId", peer.id)
                                put("selfDeviceName", state.deviceName.trim())
                                put("expectedPartnerName", peer.deviceName.trim())
                            })
                            break
                        }
                    }
                }
            }

            "pair:incoming" -> {
                val reqId = obj.optString("requestId")
                val from = PeerInfo.fromJson(obj.getJSONObject("fromPeer"))
                _uiState.update { it.copy(incomingRequestId = reqId, incomingFromPeer = from) }
            }

            "pair:auto-verify" -> {
                val reqId = obj.optString("requestId")
                val expectedSelf = obj.optString("expectedSelfName").trim()
                val expectedPartner = obj.optString("expectedPartnerName").trim()
                val state = _uiState.value
                val approved = state.deviceName.trim() == expectedSelf &&
                    state.coupledDevices.any {
                        it.selfDeviceName == expectedSelf && it.partnerDeviceName == expectedPartner
                    }
                sendControlJson(JSONObject().apply {
                    put("type", "pair:auto-verify-result")
                    put("requestId", reqId)
                    put("approved", approved)
                })
            }

            "pair:rejected" -> {
                val reason = obj.optString("reason", "接続が拒否されました")
                _uiState.update { it.copy(outgoingTargetName = null, pairError = reason) }
                appendLog(LogLevel.WARN, "ws", reason)
            }

            "pair:outgoing-ack" -> {
                val target = obj.optJSONObject("targetPeer")?.let { PeerInfo.fromJson(it) }
                if (target != null) {
                    _uiState.update { it.copy(outgoingTargetName = target.deviceName) }
                }
            }

            "pair:request-cancelled" -> {
                _uiState.update { it.copy(incomingRequestId = null, incomingFromPeer = null) }
            }

            "pair:auto-connect-declined" -> {
                val reason = obj.optString("reason", "")
                if (reason.isNotEmpty()) {
                    appendLog(LogLevel.WARN, "ws", reason)
                }
            }

            "pair:partner-reconnecting" -> {
                val name = obj.optString("deviceName", "相手端末")
                appendLog(LogLevel.WARN, "ws", "$name が再接続中（猶予ウィンドウ内）...")
            }

            "pair:state" -> {
                val sessionId = obj.optString("sessionId")
                val selfId = obj.optString("selfId")
                val previousSessionId = _uiState.value.sessionId
                val arr = obj.optJSONArray("peers") ?: JSONArray()
                var partner: PeerInfo? = null
                var selfPeer: PeerInfo? = null
                for (i in 0 until arr.length()) {
                    val p = PeerInfo.fromJson(arr.getJSONObject(i))
                    if (p.id == selfId) selfPeer = p else partner = p
                }
                if (selfPeer != null && selfPeer.role != _uiState.value.role) {
                    persistence.saveRole(selfPeer.role)
                }
                if (partner != null) {
                    recordCoupledDevice(partner.deviceName)
                }
                _uiState.update {
                    it.copy(
                        sessionId = sessionId,
                        partnerPeer = partner,
                        role = selfPeer?.role ?: it.role,
                        remoteFolderName = partner?.folderName ?: "",
                        outgoingTargetName = null,
                        pairError = null
                    )
                }
                if (sessionId != previousSessionId || laneManager.openLaneCount() == 0) {
                    laneManager.connect(toWsBase(_uiState.value.serverUrl), sessionId, deviceId)
                    appendLog(LogLevel.SUCCESS, "ws", "ペアリング確立 (4並列レーン起動): ${partner?.deviceName ?: ""}")
                    sendLocalTree()
                }
                maybeTriggerAutoTransfer()
            }

            "pair:left" -> {
                txPipeline?.cancel()
                rxPipeline?.reset("")
                laneManager.disconnect()
                SyncForegroundService.stop(appContext)
                _uiState.update {
                    it.copy(
                        sessionId = null,
                        partnerPeer = null,
                        remoteFolderName = "",
                        remoteFolders = emptyList(),
                        isBusy = false,
                        phase = "切断"
                    )
                }
            }

            "sync:scan-complete" -> {
                val fName = obj.optString("folderName", "")
                val fCount = obj.optInt("fileCount", 0)
                appendLog(LogLevel.INFO, "scan", "相手端末のスキャン完了を受信: $fName (${fCount}件)")
                maybeTriggerAutoTransfer()
            }

            "sync:request-tree" -> sendLocalTree()

            "sync:tree" -> {
                val fName = obj.optString("folderName", "")
                val arr = obj.optJSONArray("files") ?: JSONArray()
                val list = ArrayList<FileEntryMeta>(arr.length())
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    list.add(FileEntryMeta(o.optString("relativePath"), o.optLong("size"), o.optLong("lastModified")))
                }
                _uiState.update {
                    it.copy(
                        remoteFolderName = fName,
                        remoteFolders = DiffAndTreeEngine.buildFolderSummaries(list)
                    )
                }
            }

            "sync:trigger-diff" -> {
                if (_uiState.value.role == DeviceRole.SENDER) previewDiff()
            }

            "sync:trigger-copy" -> {
                if (_uiState.value.role == DeviceRole.SENDER) startSync(manual = true)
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
                    remoteManifest[k] = ManifestEntry.fromJson(mObj.getJSONObject(k))
                }
            }

            "sync:dest-manifest-chunk" -> {
                val mObj = obj.optJSONObject("manifest") ?: return
                val keys = mObj.keys()
                while (keys.hasNext()) {
                    val k = keys.next()
                    remoteManifest[k] = ManifestEntry.fromJson(mObj.getJSONObject(k))
                }
            }

            "sync:dest-index-chunk" -> {
                val arr = obj.optJSONArray("files") ?: return
                for (i in 0 until arr.length()) {
                    val f = arr.getJSONObject(i)
                    val meta = FileEntryMeta(
                        relativePath = f.optString("relativePath"),
                        size = f.optLong("size"),
                        lastModified = f.optLong("lastModified")
                    )
                    remoteFilesByPath[meta.relativePath] = meta
                }
            }

            "sync:dest-index-end" -> {
                val reqId = obj.optString("requestId")
                destIndexWaiters.remove(reqId)?.complete(Unit)
            }

            "sync:start" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val tid = obj.optString("transferId")
                currentTransferId = tid
                transferStartedAt = System.currentTimeMillis()
                writeStartLogged = false
                pendingWritten.clear()
                rxPipeline?.startTransfer(tid)
                SyncForegroundService.startOrUpdate(appContext, "SAF受信 & 書込パイプライン稼働中")
                val totalToCopy = obj.optInt("totalFilesToCopy", 0)
                val skipped = obj.optInt("skippedFiles", 0)
                val totalBytes = obj.optLong("totalBytesToCopy", 0L)
                appendLog(LogLevel.INFO, "sync", "受信先で転送受信を開始しました: コピー予定 ${totalToCopy}件 / スキップ ${skipped}件")
                _uiState.update {
                    it.copy(
                        isBusy = true,
                        phase = "受信中",
                        totalFilesToCopy = totalToCopy,
                        completedFiles = 0,
                        skippedFiles = skipped,
                        failedFiles = 0,
                        totalBytesToCopy = totalBytes,
                        transferredBytes = 0L
                    )
                }
            }

            "sync:flow-control" -> {
                txPipeline?.setRemotePaused(obj.optBoolean("paused", false))
                _uiState.update { it.copy(writePaused = obj.optBoolean("paused", false)) }
            }

            "file:ack" -> {
                ackedPaths.add(obj.optString("relativePath"))
                _uiState.update { it.copy(completedFiles = ackedPaths.size) }
            }

            "file:ack-batch" -> {
                val items = obj.optJSONArray("items") ?: return
                for (i in 0 until items.length()) {
                    ackedPaths.add(items.getJSONObject(i).optString("relativePath"))
                }
                _uiState.update { it.copy(completedFiles = ackedPaths.size) }
            }

            "sync:delete-files" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val arr = obj.optJSONArray("paths") ?: return
                val engine = safEngine ?: return
                scope.launch {
                    var deleted = 0
                    for (i in 0 until arr.length()) {
                        val rel = arr.optString(i)
                        if (rel.isNotEmpty() && engine.deleteRelativeFile(rel)) {
                            localFilesByPath.remove(rel)
                            destManifest.remove(rel)
                            deleted++
                        }
                    }
                    sendControlJson(JSONObject().apply {
                        put("type", "sync:delete-ack")
                        put("deletedCount", deleted)
                    })
                }
            }

            "sync:verify-written" -> {
                val tid = obj.optString("transferId")
                val reqId = obj.optString("requestId")
                val items = obj.optJSONArray("items") ?: JSONArray()
                scope.launch { performPostWriteShaVerification(tid, reqId, items) }
            }

            "sync:verify-result" -> {
                val reqId = obj.optString("requestId")
                val verified = obj.optJSONArray("verifiedPaths") ?: JSONArray()
                val failed = obj.optJSONArray("failedItems") ?: JSONArray()
                val paths = List(verified.length()) { i -> verified.optString(i) }
                verifyWaiters.remove(reqId)?.complete(paths to failed.length())
            }

            "sync:complete" -> {
                if (_uiState.value.role != DeviceRole.RECEIVER) return
                val engine = safEngine
                for ((k, v) in pendingWritten) destManifest[k] = v
                pendingWritten.clear()
                val unchanged = obj.optJSONArray("unchangedManifestUpdates")
                if (unchanged != null) {
                    for (i in 0 until unchanged.length()) {
                        val me = ManifestEntry.fromJson(unchanged.getJSONObject(i))
                        destManifest[me.relativePath] = me
                    }
                }
                if (engine != null) {
                    scope.launch {
                        try {
                            engine.writeManifest(destManifest)
                        } catch (t: Throwable) {
                            appendLog(LogLevel.WARN, "sync", "マニフェスト保存警告: ${t.message}")
                        }
                    }
                }
                SyncForegroundService.stop(appContext)
                val completedAt = System.currentTimeMillis()
                val state = _uiState.value
                val record = SyncRecord(
                    id = currentTransferId.ifEmpty { UUID.randomUUID().toString() },
                    role = DeviceRole.RECEIVER,
                    folderName = state.folderName,
                    peerName = state.partnerPeer?.deviceName ?: "送信元",
                    startedAt = transferStartedAt.takeIf { it > 0L } ?: completedAt,
                    completedAt = completedAt,
                    totalFilesScanned = state.scannedCount,
                    copiedFiles = state.completedFiles,
                    skippedFiles = state.skippedFiles,
                    deletedFiles = 0,
                    bytesTransferred = state.transferredBytes,
                    bytesSaved = 0L,
                    status = "completed"
                )
                appendSyncHistory(record)
                val snapshotFiles = localFilesByPath.values.toList()
                _uiState.update {
                    it.copy(
                        isBusy = false,
                        phase = "完了",
                        localFolders = DiffAndTreeEngine.buildFolderSummaries(snapshotFiles),
                        copyResult = CopyResultSummary(
                            status = "completed",
                            folderName = state.folderName,
                            peerName = state.partnerPeer?.deviceName ?: "送信元",
                            durationMs = completedAt - record.startedAt,
                            totalFilesScanned = state.scannedCount,
                            copiedFiles = state.completedFiles,
                            skippedFiles = state.skippedFiles,
                            deletedFiles = 0,
                            failedFiles = state.failedFiles,
                            verifiedFiles = state.completedFiles,
                            bytesTransferred = state.transferredBytes,
                            bytesSaved = 0L
                        )
                    )
                }
                appendLog(LogLevel.SUCCESS, "sync", "受信・マニフェスト保存が完了しました")
            }

            "sync:cancel" -> {
                txPipeline?.cancel()
                rxPipeline?.reset("")
                SyncForegroundService.stop(appContext)
                _uiState.update { it.copy(isBusy = false, phase = "キャンセル") }
            }
        }
    }

    private fun sendLocalTree() {
        val state = _uiState.value
        if (state.sessionId == null || state.folderName.isEmpty()) return
        val files = localFilesByPath.values.take(3000)
        val arr = JSONArray()
        for (f in files) {
            arr.put(JSONObject().apply {
                put("relativePath", f.relativePath)
                put("size", f.size)
                put("lastModified", f.lastModified)
            })
        }
        sendControlJson(JSONObject().apply {
            put("type", "sync:tree")
            put("role", state.role.wireValue)
            put("folderName", state.folderName)
            put("files", arr)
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

    private fun performPostWriteShaVerification(transferId: String, requestId: String, items: JSONArray) {
        val engine = safEngine ?: return
        _uiState.update { it.copy(phase = "書込後 SHA-256 検証中...") }
        val verified = JSONArray()
        val failed = JSONArray()
        for (i in 0 until items.length()) {
            val it = items.getJSONObject(i)
            val relPath = it.optString("relativePath")
            val expectedSize = it.optLong("expectedSize", 0L)
            val expectedHash = it.optString("expectedHash", "")
            try {
                val (actualSize, actualHash) = engine.computeSha256Direct(relPath, directPool)
                if (actualSize == expectedSize && (expectedHash.isEmpty() || expectedHash == actualHash)) {
                    verified.put(relPath)
                    pendingWritten[relPath]?.let { pending ->
                        destManifest[relPath] = pending.copy(sourceHash = actualHash)
                    }
                    pendingWritten.remove(relPath)
                } else {
                    destManifest.remove(relPath)
                    pendingWritten.remove(relPath)
                    localFilesByPath.remove(relPath)
                    failed.put(JSONObject().apply {
                        put("relativePath", relPath)
                        put("reason", "SHA-256 またはサイズ不一致")
                        put("expectedSize", expectedSize)
                        put("actualSize", actualSize)
                    })
                }
            } catch (t: Throwable) {
                destManifest.remove(relPath)
                failed.put(JSONObject().apply {
                    put("relativePath", relPath)
                    put("reason", t.message ?: "検証失敗")
                    put("expectedSize", expectedSize)
                })
            }
        }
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
        sendControlJson(JSONObject().apply {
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
        })
    }

    private fun sendPeerUpdate() {
        val state = _uiState.value
        sendControlJson(JSONObject().apply {
            put("type", "peer:update")
            put("role", state.role.wireValue)
            put("deviceName", state.deviceName)
            if (state.folderName.isNotEmpty()) put("folderName", state.folderName)
            put("storageMode", "saf-native")
            put("ready", state.scanDone)
            put("fileCount", state.scannedCount)
            put("totalBytes", state.scannedTotalBytes)
        })
    }

    private fun sendControlJson(obj: JSONObject) {
        controlWs?.send(obj.toString())
    }

    fun destroy() {
        txPipeline?.shutdown()
        rxPipeline?.shutdown()
        laneManager.disconnect()
        controlWs?.close(1000, "destroy")
        scanExecutor.shutdownNow()
        directPool.clear()
        SyncForegroundService.stop(appContext)
    }
}
