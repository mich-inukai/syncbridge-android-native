package com.syncbridge.nativeapp.sync

import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.PowerManager
import android.provider.Settings
import com.syncbridge.nativeapp.p2p.P2pLanNode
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
import com.syncbridge.nativeapp.protocol.DiffStatus
import com.syncbridge.nativeapp.protocol.DiffSummary
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.FolderSummaryNode
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.protocol.ManifestEntry
import com.syncbridge.nativeapp.protocol.PeerInfo
import com.syncbridge.nativeapp.protocol.PeerTransport
import com.syncbridge.nativeapp.protocol.SavedFolderProfile
import com.syncbridge.nativeapp.protocol.StorageIoMode
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncRecord
import com.syncbridge.nativeapp.protocol.SyncScope
import com.syncbridge.nativeapp.protocol.TransferStatPoint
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
import java.util.Collections
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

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
    val coupledDevices: List<CoupledDeviceEntry> = emptyList(),
    val syncHistory: List<SyncRecord> = emptyList(),
    val copyResult: CopyResultSummary? = null,
    val batteryOptimizationIgnored: Boolean = false,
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
 * - P2P-first LAN discovery & 4-lane direct transport (NsdManager + UDP broadcast/multicast +
 *   embedded RFC 6455 WebSocket server). No relay server required for device-to-device P2P.
 * - Optional Relay Server mode (off by default) for connecting with SyncBridge Web or across WAN.
 * - Dual storage I/O engine: direct POSIX File/FileChannel when All-Files permission is granted,
 *   with automatic fast DocumentsContract/ParcelFileDescriptor SAF fallback.
 * - Multi-worker parallel storage reader + parallel SHA-256 verification + real-time 4-series stats.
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

    private val directPool = DirectBufferPool(maxPooledBytes = 128L * 1024L * 1024L)
    private val deviceId = persistence.getDeviceId()
    private val tabId = UUID.randomUUID().toString()

    private var controlWs: WebSocket? = null
    private var p2pControlWs: WebSocket? = null
    private var safEngine: StorageSafEngine? = null
    private var rxPipeline: ReceiverWritePipeline? = null
    private var txPipeline: SenderReadPipeline? = null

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
    private val relayConnecting = AtomicBoolean(false)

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
        onLog = { msg -> appendLog(LogLevel.INFO, "p2p", msg) }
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
    private var lastStatSampleSec = -1
    @Volatile
    private var readStartLogged = false
    @Volatile
    private var writeStartLogged = false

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
            batteryOptimizationIgnored = checkBatteryOptimizationIgnored()
        )
    )
    val uiState: StateFlow<SyncUiState> = _uiState.asStateFlow()

    init {
        p2pNode.start(buildSelfBeaconState())
        refreshP2pEndpointStatus()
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
                    _uiState.update {
                        it.copy(
                            laneSnapshots = laneManager.getSnapshots(),
                            bufferHitRatePct = directPool.hitRatePercent()
                        )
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
                if (tick % 6 == 0) {
                    refreshP2pEndpointStatus()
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

    private fun appendTransferStatSample(elapsedSec: Int) {
        lastStatSampleSec = elapsedSec
        _uiState.update { state ->
            val point = TransferStatPoint(
                elapsedSec = elapsedSec,
                speedBytesPerSec = if (state.writePaused) 0L else state.speedBps,
                readBytesPerSec = state.readSpeedBps,
                writeBytesPerSec = state.writeSpeedBps,
                transferredBytes = state.transferredBytes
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
                transferStats = listOf(TransferStatPoint(0, 0L, 0L, 0L, 0L))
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
                transferredBytes = state.transferredBytes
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
                hasAllFilesAccess = nowStorage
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

    fun connect(silentIfOffline: Boolean = false) {
        if (!_uiState.value.relayEnabled) return
        val server = _uiState.value.serverUrl.trim()
        if (server.isEmpty()) return
        if (!relayConnecting.compareAndSet(false, true)) return

        controlWs?.close(1000, "reconnect")
        val wsUrl = "${toWsBase(server)}/ws"
        if (!silentIfOffline) {
            appendLog(LogLevel.INFO, "ws", "中継サーバーへ接続中: $wsUrl")
        }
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

    fun coupleDevice(partnerName: String) {
        val cleanPartner = partnerName.trim().take(40)
        val selfName = _uiState.value.deviceName.trim()
        if (cleanPartner.isEmpty() || selfName.isEmpty()) return
        if (cleanPartner == selfName) {
            _uiState.update { it.copy(pairError = "この端末と同じ名前はカップリング登録できません") }
            return
        }
        suppressedAutoPairDevices.remove(cleanPartner)
        autoVerifyAttemptedAt.keys.removeAll { it.endsWith("::$cleanPartner") }
        recordCoupledDevice(cleanPartner)
        appendLog(LogLevel.SUCCESS, "pair", "カップリング登録しました: $selfName ↔ $cleanPartner")
        maybeAutoConnectCoupledPeer(_uiState.value.discoveredPeers)
    }

    fun removeCoupledDevice(selfName: String, partnerName: String) {
        val updated = _uiState.value.coupledDevices.filterNot {
            it.selfDeviceName == selfName && it.partnerDeviceName == partnerName
        }
        persistence.saveCoupledDevices(updated)
        _uiState.update { it.copy(coupledDevices = updated) }
        appendLog(LogLevel.INFO, "pair", "カップリング解除: $selfName ↔ $partnerName")
    }

    fun setAutoCoupleEnabled(enabled: Boolean) {
        persistence.setAutoCoupleEnabled(enabled)
        _uiState.update { it.copy(autoCoupleEnabled = enabled) }
        if (enabled) {
            autoVerifyAttemptedAt.clear()
            suppressedAutoPairDevices.clear()
            maybeAutoConnectCoupledPeer(_uiState.value.discoveredPeers)
        }
    }

    fun connectCoupledPartner(partnerName: String) {
        val target = _uiState.value.discoveredPeers.find {
            it.deviceName.trim() == partnerName.trim() && !it.busy
        }
        if (target == null) {
            _uiState.update {
                it.copy(pairError = "「$partnerName」はまだ検出されていません（再検索をお試しください）")
            }
            refreshDiscovery()
            return
        }
        requestPair(target.id)
    }

    fun rescanActiveFolder() {
        val uri = activeTreeUri ?: return
        selectFolderUri(uri)
    }

    fun selectFolderUri(treeUri: Uri) {
        activeTreeUri = treeUri
        val engine = StorageSafEngine(appContext, treeUri)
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
                    appendLog(
                        LogLevel.INFO,
                        "worker",
                        "受信先書き込み開始 (${engine.ioMode.labelJa} + DirectBuffer): $activePath"
                    )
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
            onProgress = { delta, netSendBps, readBps, readQ, currentFile ->
                if (!readStartLogged && delta > 0L) {
                    readStartLogged = true
                    appendLog(
                        LogLevel.INFO,
                        "worker",
                        "並列読込 (${engine.ioMode.labelJa}) & 4レーン転送開始: $currentFile"
                    )
                }
                _uiState.update {
                    it.copy(
                        transferredBytes = it.transferredBytes + delta,
                        speedBps = netSendBps,
                        readSpeedBps = readBps,
                        readQueueBytes = readQ,
                        activeFilePath = currentFile,
                        phase = "送信中",
                        bufferHitRatePct = directPool.hitRatePercent()
                    )
                }
            },
            onHashComputed = { relPath, sha -> computedSourceHashes[relPath] = sha },
            onError = { path, err -> appendLog(LogLevel.ERROR, "worker", "読込エラー ($path): $err") },
            onAllEnqueued = {
                appendLog(LogLevel.INFO, "sync", "全チャンク送信完了 — 書込後並列 SHA-256 検証を実行します")
                scope.launch { finalizeSenderTransferAfterVerify() }
            }
        )

        _uiState.update {
            it.copy(
                folderName = "走査準備中...",
                ioMode = engine.ioMode,
                isScanning = true,
                scanDone = false,
                phase = "高速走査中 (${engine.ioMode.labelJa})...",
                diffSummary = null
            )
        }

        scanExecutor.execute {
            try {
                val t0 = System.currentTimeMillis()
                val folderName = engine.getRootFolderName()
                _uiState.update { it.copy(folderName = folderName) }
                appendLog(LogLevel.INFO, "scan", "スキャン開始 [${engine.ioMode.labelJa}]: $folderName")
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
                val scanMs = (System.currentTimeMillis() - t0).coerceAtLeast(1L)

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
                        ioMode = engine.ioMode,
                        scannedCount = files.size,
                        scannedTotalBytes = totalBytes,
                        localFolders = folders,
                        phase = "走査完了 (${files.size}件 · ${scanMs}ms)"
                    )
                }
                appendLog(
                    LogLevel.SUCCESS,
                    "scan",
                    "スキャン完了 [${engine.ioMode.labelJa}]: $folderName (${files.size}件 / ${scanMs}ms)"
                )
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

            val attemptKey = "${peer.id}::$partnerName"
            val lastAttempt = autoVerifyAttemptedAt[attemptKey] ?: 0L
            if (now - lastAttempt < 10_000L) continue
            autoVerifyAttemptedAt[attemptKey] = now

            if (peer.transport == PeerTransport.P2P_LAN && !peer.host.isNullOrEmpty() && peer.port != null) {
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
        if (target != null && target.transport == PeerTransport.P2P_LAN && !target.host.isNullOrEmpty() && target.port != null) {
            initiateP2pClientConnection(target, isAutoConnect = false)
            return
        }
        if (!_uiState.value.relayEnabled || !_uiState.value.wsConnected) {
            _uiState.update { it.copy(pairError = "P2Pで検出された相手のみ接続可能です（Web版等は中継設定を有効化してください）") }
            return
        }
        _uiState.update { it.copy(outgoingTargetName = target?.deviceName, pairError = null) }
        controlWs?.send(JSONObject().apply {
            put("type", "pair:request")
            put("targetPeerId", targetPeerId)
        }.toString())
    }

    private fun initiateP2pClientConnection(peer: PeerInfo, isAutoConnect: Boolean) {
        val host = peer.host ?: return
        val port = peer.port ?: return
        p2pControlWs?.close(1000, "reconnect")
        p2pControlWs = null
        activeP2pTargetHost = host
        activeP2pTargetPort = port
        activeControlTransport = ActiveControlTransport.P2P_CLIENT

        if (!isAutoConnect) {
            _uiState.update { it.copy(outgoingTargetName = peer.deviceName, pairError = null) }
            appendLog(LogLevel.INFO, "p2p", "P2P直接接続を要求中: ${peer.deviceName} ($host:$port)")
        } else {
            appendLog(LogLevel.INFO, "p2p", "カップリング済み端末へP2P自動接続を試行: ${peer.deviceName} ($host:$port)")
        }

        val req = Request.Builder().url("ws://$host:$port/ws").build()
        p2pControlWs = httpClient.newWebSocket(req, object : WebSocketListener() {
            override fun onOpen(webSocket: WebSocket, response: Response) {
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
            }

            override fun onMessage(webSocket: WebSocket, text: String) {
                handleControlJson(text, fromP2p = true, p2pConnId = null)
            }

            override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                webSocket.close(1000, null)
                handleP2pClientDisconnected()
            }

            override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                handleP2pClientDisconnected()
            }

            override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
                val wasPaired = _uiState.value.sessionId != null && _uiState.value.transportMode == PeerTransport.P2P_LAN
                handleP2pClientDisconnected()
                if (!isAutoConnect || wasPaired) {
                    _uiState.update {
                        it.copy(pairError = "P2P直接接続エラー: ${t.message ?: "接続失敗"}")
                    }
                }
            }
        })
    }

    private fun handleP2pClientDisconnected() {
        val wasP2pClient = activeControlTransport == ActiveControlTransport.P2P_CLIENT
        p2pControlWs = null
        activeP2pTargetHost = null
        activeP2pTargetPort = null
        if (wasP2pClient) {
            activeControlTransport = ActiveControlTransport.NONE
            if (_uiState.value.sessionId != null) {
                clearSessionState("相手端末から切断されました")
            } else {
                _uiState.update { it.copy(outgoingTargetName = null) }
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

    fun cancelOutgoingPair() {
        if (activeControlTransport == ActiveControlTransport.P2P_CLIENT && _uiState.value.sessionId == null) {
            p2pControlWs?.send(JSONObject().put("type", "pair:cancel-request").toString())
            p2pControlWs?.close(1000, "cancelled")
            p2pControlWs = null
            activeControlTransport = ActiveControlTransport.NONE
        } else if (_uiState.value.wsConnected) {
            controlWs?.send(JSONObject().put("type", "pair:cancel-request").toString())
        }
        _uiState.update { it.copy(outgoingTargetName = null, pairError = null) }
    }

    fun respondPair(accept: Boolean) {
        val reqId = _uiState.value.incomingRequestId ?: return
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
        val newSessionId = "p2p-${UUID.randomUUID()}"
        activeControlTransport = ActiveControlTransport.P2P_HOST
        activeP2pHostConnId = connId

        val selfPeer = buildSelfPeerInfo(
            PeerTransport.P2P_LAN,
            p2pNode.getLocalIpv4Address(),
            p2pNode.listeningPort
        )
        laneManager.attachHostLaneBridge(p2pNode.hostDataLaneBridge)

        val stateMsg = JSONObject().apply {
            put("type", "pair:state")
            put("sessionId", newSessionId)
            put("selfId", partner.id)
            put("transport", PeerTransport.P2P_LAN.name)
            put("peers", JSONArray().apply {
                put(selfPeer.toJson())
                put(partner.toJson())
            })
        }
        p2pNode.sendHostControlJson(connId, stateMsg)

        recordCoupledDevice(partner.deviceName)
        _uiState.update {
            it.copy(
                sessionId = newSessionId,
                partnerPeer = partner,
                transportMode = PeerTransport.P2P_LAN,
                remoteFolderName = partner.folderName ?: "",
                outgoingTargetName = null,
                pairError = null
            )
        }
        p2pNode.updateSelfState(buildSelfBeaconState())
        appendLog(LogLevel.SUCCESS, "p2p", "P2P直接セッション確立 (4並列レーン待機): ${partner.deviceName}")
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
        txPipeline?.cancel()
        rxPipeline?.reset("")
        laneManager.disconnect()
        SyncForegroundService.stop(appContext)
        _uiState.update {
            it.copy(
                sessionId = null,
                partnerPeer = null,
                transportMode = null,
                remoteFolderName = "",
                remoteFolders = emptyList(),
                outgoingTargetName = null,
                isBusy = false,
                phase = phaseLabel
            )
        }
        p2pNode.updateSelfState(buildSelfBeaconState())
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
            resetTransferStats(transferStartedAt)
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

            SyncForegroundService.startOrUpdate(appContext, "並列読込 & 4レーンP2P送信中...")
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
        finalizeTransferStats(System.currentTimeMillis())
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
            _uiState.update { it.copy(phase = "書込後 SHA-256 並列検証中...") }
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
        finalizeTransferStats(completedAt)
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

    private fun handleControlJson(raw: String, fromP2p: Boolean, p2pConnId: String?) {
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
                    list.add(PeerInfo.fromJson(arr.getJSONObject(i), PeerTransport.RELAY))
                }
                relayPeersCache = list
                rebuildDiscoveredPeers()
            }

            "pair:incoming" -> {
                val reqId = obj.optString("requestId")
                val from = PeerInfo.fromJson(obj.getJSONObject("fromPeer"), PeerTransport.RELAY)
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
                    p2pControlWs?.close(1000, "rejected")
                    p2pControlWs = null
                    activeControlTransport = ActiveControlTransport.NONE
                }
                _uiState.update { it.copy(outgoingTargetName = null, pairError = reason) }
                appendLog(LogLevel.WARN, "ws", reason)
            }

            "pair:outgoing-ack" -> {
                val target = obj.optJSONObject("targetPeer")?.let {
                    PeerInfo.fromJson(it, if (fromP2p) PeerTransport.P2P_LAN else PeerTransport.RELAY)
                }
                if (target != null) {
                    _uiState.update { it.copy(outgoingTargetName = target.deviceName) }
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
                    p2pControlWs?.close(1000, "declined")
                    p2pControlWs = null
                    activeControlTransport = ActiveControlTransport.NONE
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
                val selfId = obj.optString("selfId")
                val previousSessionId = _uiState.value.sessionId
                val transport = if (fromP2p) PeerTransport.P2P_LAN else PeerTransport.RELAY
                if (!fromP2p) {
                    activeControlTransport = ActiveControlTransport.RELAY
                }
                val arr = obj.optJSONArray("peers") ?: JSONArray()
                var partner: PeerInfo? = null
                var selfPeer: PeerInfo? = null
                for (i in 0 until arr.length()) {
                    val p = PeerInfo.fromJson(arr.getJSONObject(i), transport)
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
                        transportMode = transport,
                        role = selfPeer?.role ?: it.role,
                        remoteFolderName = partner?.folderName ?: "",
                        outgoingTargetName = null,
                        pairError = null
                    )
                }
                p2pNode.updateSelfState(buildSelfBeaconState())
                if (sessionId != previousSessionId || laneManager.openLaneCount() == 0) {
                    val laneBase = if (fromP2p) {
                        val h = activeP2pTargetHost ?: partner?.host ?: ""
                        val pt = activeP2pTargetPort ?: partner?.port ?: 0
                        "ws://$h:$pt"
                    } else {
                        toWsBase(_uiState.value.serverUrl)
                    }
                    laneManager.connect(laneBase, sessionId, deviceId)
                    appendLog(
                        LogLevel.SUCCESS,
                        if (fromP2p) "p2p" else "ws",
                        "ペアリング確立 [${transport.labelJa}] (4並列レーン起動): ${partner?.deviceName ?: ""}"
                    )
                    sendLocalTree()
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
                _uiState.update {
                    it.copy(
                        partnerPeer = updatedPartner,
                        remoteFolderName = updatedPartner.folderName ?: it.remoteFolderName
                    )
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
                resetTransferStats(transferStartedAt)
                writeStartLogged = false
                pendingWritten.clear()
                rxPipeline?.startTransfer(tid)
                SyncForegroundService.startOrUpdate(appContext, "ダイレクト書込パイプライン稼働中")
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
                val remoteWriteBps = if (obj.has("writeBytesPerSec")) obj.optLong("writeBytesPerSec", 0L) else null
                _uiState.update {
                    it.copy(
                        writePaused = obj.optBoolean("paused", false),
                        writeSpeedBps = remoteWriteBps ?: it.writeSpeedBps
                    )
                }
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
                finalizeTransferStats(completedAt)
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
                finalizeTransferStats(System.currentTimeMillis())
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

    /**
     * Multi-threaded parallel post-write SHA-256 verification across up to 4 CPU workers
     * using Direct ByteBuffers from DirectBufferPool.
     */
    private fun performPostWriteShaVerification(transferId: String, requestId: String, items: JSONArray) {
        val engine = safEngine ?: return
        _uiState.update { it.copy(phase = "書込後 SHA-256 並列検証中...") }
        val total = items.length()
        val verifiedList = Collections.synchronizedList(ArrayList<String>(total))
        val failedList = Collections.synchronizedList(ArrayList<JSONObject>())

        if (total > 0) {
            val tasks = ArrayList<JSONObject>(total)
            for (i in 0 until total) tasks.add(items.getJSONObject(i))

            val workers = total.coerceIn(1, 4)
            val pool = Executors.newFixedThreadPool(workers) { r ->
                Thread(r, "SyncBridge-ShaVerify").apply { isDaemon = true }
            }
            val nextIdx = java.util.concurrent.atomic.AtomicInteger(0)
            val latch = CountDownLatch(workers)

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
                                val (actualSize, actualHash) = engine.computeSha256Direct(relPath, directPool)
                                if (actualSize == expectedSize && (expectedHash.isEmpty() || expectedHash == actualHash)) {
                                    verifiedList.add(relPath)
                                    pendingWritten[relPath]?.let { pending ->
                                        destManifest[relPath] = pending.copy(sourceHash = actualHash)
                                    }
                                    pendingWritten.remove(relPath)
                                } else {
                                    destManifest.remove(relPath)
                                    pendingWritten.remove(relPath)
                                    localFilesByPath.remove(relPath)
                                    failedList.add(JSONObject().apply {
                                        put("relativePath", relPath)
                                        put("reason", "SHA-256 またはサイズ不一致")
                                        put("expectedSize", expectedSize)
                                        put("actualSize", actualSize)
                                    })
                                }
                            } catch (t: Throwable) {
                                destManifest.remove(relPath)
                                failedList.add(JSONObject().apply {
                                    put("relativePath", relPath)
                                    put("reason", t.message ?: "検証失敗")
                                    put("expectedSize", expectedSize)
                                })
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
                pool.shutdown()
            }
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

    private fun sendPeerUpdate() {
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
    }

    fun destroy() {
        p2pNode.shutdown()
        txPipeline?.shutdown()
        rxPipeline?.shutdown()
        laneManager.disconnect()
        p2pControlWs?.close(1000, "destroy")
        controlWs?.close(1000, "destroy")
        scanExecutor.shutdownNow()
        directPool.clear()
        SyncForegroundService.stop(appContext)
    }
}
