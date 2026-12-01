package com.syncbridge.nativeapp

import android.Manifest
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.Checkbox
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.LinearProgressIndicator
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.Tab
import androidx.compose.material3.TabRow
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.content.ContextCompat
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.DiffStatus
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.protocol.PeerTransport
import com.syncbridge.nativeapp.protocol.SyncScope
import com.syncbridge.nativeapp.sync.SyncBridgeEngine
import com.syncbridge.nativeapp.sync.SyncUiState
import com.syncbridge.nativeapp.ui.TransferStatsCard
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

class MainActivity : ComponentActivity() {
    private lateinit var engine: SyncBridgeEngine

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        engine = SyncBridgeEngine(applicationContext)

        val notificationLauncher =
            registerForActivityResult(ActivityResultContracts.RequestPermission()) {}
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS)
                != PackageManager.PERMISSION_GRANTED
            ) {
                notificationLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }

        setContent {
            MaterialTheme {
                Surface(
                    modifier = Modifier.fillMaxSize(),
                    color = Color(0xFFF8FAFC)
                ) {
                    SyncBridgeNativeApp(engine)
                }
            }
        }
    }

    override fun onResume() {
        super.onResume()
        if (::engine.isInitialized) {
            engine.refreshBatteryStatus()
        }
    }

    override fun onDestroy() {
        engine.destroy()
        super.onDestroy()
    }
}

@Composable
private fun SyncBridgeNativeApp(engine: SyncBridgeEngine) {
    val state by engine.uiState.collectAsState()
    var selectedTab by remember { mutableIntStateOf(0) }
    val tabs = listOf("ワークスペース", "同期履歴 (${state.syncHistory.size})", "詳細ログ (${state.logs.size})")

    if (state.incomingRequestId != null && state.incomingFromPeer != null) {
        AlertDialog(
            onDismissRequest = { engine.respondPair(false) },
            title = { Text("接続リクエスト") },
            text = {
                Text("${state.incomingFromPeer?.deviceName} (${state.incomingFromPeer?.role?.wireValue}) からペアリング要求が届きました。")
            },
            confirmButton = {
                Button(onClick = { engine.respondPair(true) }) {
                    Text("承認して接続")
                }
            },
            dismissButton = {
                TextButton(onClick = { engine.respondPair(false) }) {
                    Text("拒否")
                }
            }
        )
    }

    state.copyResult?.let { res ->
        AlertDialog(
            onDismissRequest = { engine.dismissCopyResult() },
            title = { Text(if (res.failedFiles == 0) "バックアップ完了" else "一部再コピーが必要") },
            text = {
                Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                    Text("対象フォルダ: ${res.folderName} ↔ ${res.peerName}")
                    Text("コピー・検証済み: ${res.copiedFiles}件")
                    Text("差分スキップ: ${res.skippedFiles}件 (節約: ${formatBytes(res.bytesSaved)})")
                    if (res.deletedFiles > 0) Text("削除同期: ${res.deletedFiles}件")
                    if (res.failedFiles > 0) Text("検証失敗: ${res.failedFiles}件", color = Color(0xFFDC2626))
                    Text("転送データ量: ${formatBytes(res.bytesTransferred)} (${res.durationMs / 1000}秒)")
                }
            },
            confirmButton = {
                Button(onClick = { engine.dismissCopyResult() }) {
                    Text("閉じる")
                }
            }
        )
    }

    Scaffold(
        topBar = {
            Column(modifier = Modifier.background(Color.White)) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 12.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Column {
                        Text(
                            text = "SyncBridge Native",
                            fontSize = 18.sp,
                            fontWeight = FontWeight.Bold,
                            color = Color(0xFF0F172A)
                        )
                        Text(
                            text = "P2P直接LAN + POSIX/SAF高速I/O + DirectBuffer + 4並列レーン",
                            fontSize = 11.sp,
                            color = Color(0xFF64748B)
                        )
                    }
                    if (state.sessionId != null) {
                        OutlinedButton(onClick = { engine.leavePair() }) {
                            Text("接続解除", fontSize = 12.sp)
                        }
                    } else {
                        Column(horizontalAlignment = Alignment.End) {
                            Text(
                                text = if (state.p2pActive) "● P2P LAN待機中" else "○ P2P起動中",
                                fontSize = 11.sp,
                                fontWeight = FontWeight.SemiBold,
                                color = if (state.p2pActive) Color(0xFF059669) else Color(0xFF64748B)
                            )
                            Text(
                                text = if (state.relayEnabled) {
                                    if (state.wsConnected) "● 中継オン (オプション)" else "○ 中継未接続"
                                } else {
                                    "● 中継サーバー不要"
                                },
                                fontSize = 10.sp,
                                fontWeight = FontWeight.Medium,
                                color = if (state.relayEnabled && state.wsConnected) Color(0xFF2563EB) else Color(0xFF64748B)
                            )
                        }
                    }
                }
                TabRow(selectedTabIndex = selectedTab) {
                    tabs.forEachIndexed { idx, label ->
                        Tab(
                            selected = selectedTab == idx,
                            onClick = { selectedTab = idx },
                            text = { Text(label, fontSize = 12.sp, maxLines = 1) }
                        )
                    }
                }
            }
        }
    ) { innerPadding ->
        Box(
            modifier = Modifier
                .fillMaxSize()
                .padding(innerPadding)
                .background(Color(0xFFF8FAFC))
        ) {
            when (selectedTab) {
                0 -> WorkspaceTab(engine, state)
                1 -> HistoryTab(engine, state)
                else -> LogsTab(engine, state)
            }
        }
    }
}

@Composable
private fun WorkspaceTab(engine: SyncBridgeEngine, state: SyncUiState) {
    val context = LocalContext.current
    var serverUrlInput by remember(state.serverUrl) { mutableStateOf(state.serverUrl) }
    var deviceNameInput by remember(state.deviceName) { mutableStateOf(state.deviceName) }
    var manualCoupleInput by remember { mutableStateOf("") }

    val folderPicker = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.OpenDocumentTree()
    ) { uri ->
        if (uri != null) {
            val flags = Intent.FLAG_GRANT_READ_URI_PERMISSION or
                Intent.FLAG_GRANT_WRITE_URI_PERMISSION
            try {
                context.contentResolver.takePersistableUriPermission(uri, flags)
            } catch (_: SecurityException) {
                // Best effort persistable grant
            }
            engine.selectFolderUri(uri)
        }
    }

    LazyColumn(
        modifier = Modifier
            .fillMaxSize()
            .padding(12.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        // Live System & Pipeline Telemetry
        item {
            PipelineDashboardCard(
                state = state,
                onRequestBatteryExemption = {
                    context.startActivity(engine.createBatteryExemptionIntent())
                },
                onRequestAllFilesAccess = {
                    context.startActivity(engine.createAllFilesAccessIntent())
                }
            )
        }

        // Unified Dual-Axis Transfer / Read / Write / Cumulative Bytes Graph
        item {
            TransferStatsCard(state)
        }

        // Section 1: Pair & Device Setup (Pure P2P LAN by default, optional Relay)
        item {
            Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
                Column(
                    modifier = Modifier.padding(14.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text("1. P2P 端末探索と接続", fontWeight = FontWeight.Bold, fontSize = 14.sp)
                            Text(
                                text = if (state.p2pAddress.isNotEmpty()) {
                                    "LAN直接探索: ${state.p2pAddress}"
                                } else {
                                    "LAN P2P探索を起動中..."
                                },
                                fontSize = 11.sp,
                                color = Color(0xFF059669)
                            )
                        }
                        if (state.sessionId == null) {
                            OutlinedButton(
                                onClick = { engine.refreshDiscovery() },
                                contentPadding = PaddingValues(horizontal = 12.dp, vertical = 4.dp)
                            ) {
                                Text("再検索", fontSize = 12.sp)
                            }
                        }
                    }

                    OutlinedTextField(
                        value = deviceNameInput,
                        onValueChange = { deviceNameInput = it },
                        label = { Text("この端末の名前") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth()
                    )

                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        OutlinedButton(
                            onClick = { engine.updateConfig(serverUrlInput, deviceNameInput, DeviceRole.SENDER) },
                            modifier = Modifier.weight(1f)
                        ) {
                            Text(if (state.role == DeviceRole.SENDER) "● 送信元 (source)" else "送信元 (source)", fontSize = 12.sp)
                        }
                        OutlinedButton(
                            onClick = { engine.updateConfig(serverUrlInput, deviceNameInput, DeviceRole.RECEIVER) },
                            modifier = Modifier.weight(1f)
                        ) {
                            Text(if (state.role == DeviceRole.RECEIVER) "● 受信先 (dest)" else "受信先 (dest)", fontSize = 12.sp)
                        }
                    }

                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        Button(
                            onClick = {
                                engine.updateConfig(serverUrlInput, deviceNameInput, state.role)
                                if (state.relayEnabled) {
                                    engine.connect(silentIfOffline = false)
                                }
                                engine.refreshDiscovery()
                            },
                            modifier = Modifier.weight(1f)
                        ) {
                            Text("設定反映・P2P再検索")
                        }
                        if (state.sessionId != null) {
                            OutlinedButton(onClick = { engine.swapRoles() }) {
                                Text("役割入替", fontSize = 12.sp)
                            }
                        }
                    }

                    OptionSwitchRow(
                        label = "中継サーバーを使用 (Web版 / 別ネットワーク接続時のみ)",
                        checked = state.relayEnabled,
                        enabled = !state.isBusy,
                        onCheckedChange = { engine.setRelayEnabled(it) }
                    )

                    if (state.relayEnabled) {
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.spacedBy(8.dp),
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            OutlinedTextField(
                                value = serverUrlInput,
                                onValueChange = { serverUrlInput = it },
                                label = { Text("中継サーバーURL") },
                                singleLine = true,
                                modifier = Modifier.weight(1f)
                            )
                            OutlinedButton(
                                onClick = {
                                    engine.updateConfig(serverUrlInput, deviceNameInput, state.role)
                                    engine.connect(silentIfOffline = false)
                                }
                            ) {
                                Text(if (state.wsConnected) "再接続" else "接続", fontSize = 12.sp)
                            }
                        }
                    }

                    state.pairError?.let {
                        Text(it, color = Color(0xFFDC2626), fontSize = 12.sp)
                    }

                    if (state.outgoingTargetName != null && state.sessionId == null) {
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .background(Color(0xFFEFF6FF), RoundedCornerShape(8.dp))
                                .padding(horizontal = 10.dp, vertical = 8.dp),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            Text(
                                "「${state.outgoingTargetName}」の承認待ち...",
                                fontSize = 12.sp,
                                fontWeight = FontWeight.Medium,
                                color = Color(0xFF1D4ED8),
                                modifier = Modifier.weight(1f)
                            )
                            TextButton(onClick = { engine.cancelOutgoingPair() }) {
                                Text("中止", fontSize = 12.sp, color = Color(0xFFDC2626))
                            }
                        }
                    }

                    if (state.partnerPeer != null) {
                        val selfNameTrimmed = state.deviceName.trim()
                        val partnerNameTrimmed = state.partnerPeer.deviceName.trim()
                        val isCoupled = state.coupledDevices.any {
                            it.selfDeviceName == selfNameTrimmed && it.partnerDeviceName == partnerNameTrimmed
                        }
                        Column(
                            modifier = Modifier
                                .fillMaxWidth()
                                .background(Color(0xFFECFDF5), RoundedCornerShape(8.dp))
                                .padding(10.dp),
                            verticalArrangement = Arrangement.spacedBy(4.dp)
                        ) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Text(
                                    "接続先: ${state.partnerPeer.deviceName} (${state.partnerPeer.role.wireValue})",
                                    fontWeight = FontWeight.SemiBold,
                                    color = Color(0xFF065F46),
                                    fontSize = 13.sp,
                                    modifier = Modifier.weight(1f)
                                )
                                Text(
                                    state.transportMode?.labelJa ?: "接続中",
                                    fontSize = 11.sp,
                                    fontWeight = FontWeight.Bold,
                                    color = Color(0xFF047857)
                                )
                            }
                            Text(
                                "フォルダ: ${state.partnerPeer.folderName ?: "未選択"} (${state.partnerPeer.fileCount ?: 0}件)",
                                color = Color(0xFF047857),
                                fontSize = 12.sp
                            )
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.End
                            ) {
                                if (isCoupled) {
                                    TextButton(onClick = {
                                        engine.removeCoupledDevice(selfNameTrimmed, partnerNameTrimmed)
                                    }) {
                                        Text("カップリング済（解除）", fontSize = 11.sp, color = Color(0xFF047857))
                                    }
                                } else {
                                    OutlinedButton(
                                        onClick = { engine.coupleDevice(partnerNameTrimmed) },
                                        contentPadding = PaddingValues(horizontal = 10.dp, vertical = 2.dp)
                                    ) {
                                        Text("カップリング登録", fontSize = 11.sp)
                                    }
                                }
                            }
                        }
                    } else {
                        HorizontalDivider()
                        Text(
                            "検出された端末 (${state.discoveredPeers.size}台)",
                            fontSize = 12.sp,
                            fontWeight = FontWeight.SemiBold
                        )
                        if (state.discoveredPeers.isEmpty()) {
                            Column(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(Color(0xFFF8FAFC), RoundedCornerShape(8.dp))
                                    .padding(10.dp),
                                verticalArrangement = Arrangement.spacedBy(4.dp)
                            ) {
                                Text(
                                    text = if (state.relayEnabled) {
                                        "同じWi-FiのP2P端末・中継サーバー上の端末を自動探索しています..."
                                    } else {
                                        "同じWi-FiのP2P端末を自動探索しています（中継サーバー不要）..."
                                    },
                                    fontSize = 12.sp,
                                    color = Color(0xFF475569)
                                )
                                Text(
                                    "相手端末でも SyncBridge ネイティブアプリを起動すると自動で一覧に表示されます。",
                                    fontSize = 11.sp,
                                    color = Color(0xFF64748B)
                                )
                            }
                        } else {
                            val selfNameTrimmed = state.deviceName.trim()
                            for (peer in state.discoveredPeers) {
                                val partnerNameTrimmed = peer.deviceName.trim()
                                val isCoupled = state.coupledDevices.any {
                                    it.selfDeviceName == selfNameTrimmed && it.partnerDeviceName == partnerNameTrimmed
                                }
                                Row(
                                    modifier = Modifier
                                        .fillMaxWidth()
                                        .background(Color(0xFFF8FAFC), RoundedCornerShape(8.dp))
                                        .padding(horizontal = 10.dp, vertical = 8.dp),
                                    horizontalArrangement = Arrangement.SpaceBetween,
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Row(
                                            verticalAlignment = Alignment.CenterVertically,
                                            horizontalArrangement = Arrangement.spacedBy(6.dp)
                                        ) {
                                            Text(
                                                peer.deviceName,
                                                fontWeight = FontWeight.Medium,
                                                fontSize = 13.sp,
                                                maxLines = 1,
                                                overflow = TextOverflow.Ellipsis
                                            )
                                            Box(
                                                modifier = Modifier
                                                    .background(
                                                        if (peer.transport == PeerTransport.P2P_LAN) Color(0xFFD1FAE5) else Color(0xFFDBEAFE),
                                                        RoundedCornerShape(4.dp)
                                                    )
                                                    .padding(horizontal = 5.dp, vertical = 1.dp)
                                            ) {
                                                Text(
                                                    text = if (peer.transport == PeerTransport.P2P_LAN) "P2P直接" else "中継",
                                                    fontSize = 10.sp,
                                                    fontWeight = FontWeight.Bold,
                                                    color = if (peer.transport == PeerTransport.P2P_LAN) Color(0xFF065F46) else Color(0xFF1E40AF)
                                                )
                                            }
                                        }
                                        Text(
                                            buildString {
                                                append("${peer.role.wireValue} · ${peer.folderName ?: "未選択"}")
                                                if (peer.transport == PeerTransport.P2P_LAN && !peer.host.isNullOrEmpty()) {
                                                    append(" · ${peer.host}")
                                                }
                                            },
                                            fontSize = 11.sp,
                                            color = Color(0xFF64748B),
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                    }
                                    Spacer(Modifier.width(6.dp))
                                    Column(
                                        horizontalAlignment = Alignment.End,
                                        verticalArrangement = Arrangement.spacedBy(2.dp)
                                    ) {
                                        Button(
                                            onClick = { engine.requestPair(peer.id) },
                                            enabled = !peer.busy,
                                            contentPadding = PaddingValues(horizontal = 12.dp, vertical = 4.dp)
                                        ) {
                                            Text(if (peer.busy) "接続中" else "接続", fontSize = 12.sp)
                                        }
                                        TextButton(
                                            onClick = {
                                                if (isCoupled) {
                                                    engine.removeCoupledDevice(selfNameTrimmed, partnerNameTrimmed)
                                                } else {
                                                    engine.coupleDevice(partnerNameTrimmed)
                                                }
                                            },
                                            contentPadding = PaddingValues(horizontal = 6.dp, vertical = 0.dp)
                                        ) {
                                            Text(
                                                if (isCoupled) "★ カップリング済" else "+ カップリング登録",
                                                fontSize = 10.sp,
                                                color = if (isCoupled) Color(0xFF059669) else Color(0xFF2563EB)
                                            )
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Section 1.5: Coupling Management Card
        item {
            Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
                Column(
                    modifier = Modifier.padding(14.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Text("端末同士のカップリング（自動接続）", fontWeight = FontWeight.Bold, fontSize = 14.sp)
                    Text(
                        "登録した相手端末が検出されると、双方の登録が一致したときに承認操作なしで自動接続します。",
                        fontSize = 11.sp,
                        color = Color(0xFF64748B)
                    )

                    OptionSwitchRow(
                        label = "カップリング済み端末の検出時に自動接続",
                        checked = state.autoCoupleEnabled,
                        enabled = true,
                        onCheckedChange = { engine.setAutoCoupleEnabled(it) }
                    )

                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.spacedBy(8.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        OutlinedTextField(
                            value = manualCoupleInput,
                            onValueChange = { manualCoupleInput = it },
                            label = { Text("相手端末名を手動登録") },
                            singleLine = true,
                            modifier = Modifier.weight(1f)
                        )
                        Button(
                            onClick = {
                                val target = manualCoupleInput.trim()
                                if (target.isNotEmpty()) {
                                    engine.coupleDevice(target)
                                    manualCoupleInput = ""
                                }
                            },
                            enabled = manualCoupleInput.trim().isNotEmpty()
                        ) {
                            Text("登録", fontSize = 12.sp)
                        }
                    }

                    val activePairs = state.coupledDevices.filter {
                        it.selfDeviceName == state.deviceName.trim()
                    }
                    if (activePairs.isEmpty()) {
                        Text(
                            "登録済みペアはまだありません（上の端末一覧の「+ カップリング登録」または名前入力で登録できます）",
                            fontSize = 11.sp,
                            color = Color(0xFF64748B)
                        )
                    } else {
                        HorizontalDivider()
                        for (c in activePairs) {
                            val onlinePeer = state.discoveredPeers.find {
                                it.deviceName.trim() == c.partnerDeviceName.trim()
                            }
                            Row(
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .background(Color(0xFFF8FAFC), RoundedCornerShape(8.dp))
                                    .padding(horizontal = 10.dp, vertical = 6.dp),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(
                                        "${c.selfDeviceName} ↔ ${c.partnerDeviceName}",
                                        fontSize = 12.sp,
                                        fontWeight = FontWeight.Medium
                                    )
                                    Text(
                                        text = when {
                                            state.partnerPeer?.deviceName?.trim() == c.partnerDeviceName.trim() -> "● 接続中"
                                            onlinePeer?.transport == PeerTransport.P2P_LAN -> "● P2P検出中 (${onlinePeer.host ?: "LAN"})"
                                            onlinePeer != null -> "● 中継サーバーでオンライン"
                                            else -> "○ 未検出"
                                        },
                                        fontSize = 10.sp,
                                        color = if (onlinePeer != null || state.partnerPeer?.deviceName?.trim() == c.partnerDeviceName.trim()) {
                                            Color(0xFF059669)
                                        } else {
                                            Color(0xFF64748B)
                                        }
                                    )
                                }
                                Row(verticalAlignment = Alignment.CenterVertically) {
                                    if (state.sessionId == null && onlinePeer != null && !onlinePeer.busy) {
                                        TextButton(onClick = {
                                            engine.connectCoupledPartner(c.partnerDeviceName)
                                        }) {
                                            Text("接続", fontSize = 11.sp)
                                        }
                                    }
                                    TextButton(onClick = {
                                        engine.removeCoupledDevice(c.selfDeviceName, c.partnerDeviceName)
                                    }) {
                                        Text("解除", fontSize = 11.sp, color = Color(0xFFDC2626))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Section 2: SAF Folder Configuration
        item {
            Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
                Column(
                    modifier = Modifier.padding(14.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Text(
                            text = if (state.role == DeviceRole.RECEIVER) "2. destination フォルダ (SAF)" else "2. source フォルダ (SAF)",
                            fontWeight = FontWeight.Bold,
                            fontSize = 14.sp
                        )
                        if (state.folderName.isNotEmpty()) {
                            TextButton(onClick = { engine.rescanActiveFolder() }, enabled = !state.isScanning) {
                                Text(if (state.isScanning) "走査中..." else "再走査", fontSize = 12.sp)
                            }
                        }
                    }

                    Text(
                        text = if (state.folderName.isNotEmpty()) {
                            "${state.folderName} · ${state.scannedCount}件 (${formatBytes(state.scannedTotalBytes)})"
                        } else {
                            "SDカードまたは端末のフォルダを選択してください"
                        },
                        fontSize = 12.sp,
                        color = Color(0xFF334155)
                    )

                    Button(
                        onClick = { folderPicker.launch(null) },
                        modifier = Modifier.fillMaxWidth()
                    ) {
                        Text("フォルダを選択 (SAF OpenDocumentTree)")
                    }

                    val roleProfiles = state.savedProfiles.filter { it.role == state.role }
                    if (roleProfiles.isNotEmpty()) {
                        HorizontalDivider()
                        Text("保存済みフォルダからワンタップ復元", fontSize = 11.sp, color = Color(0xFF64748B))
                        for (p in roleProfiles.take(4)) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween,
                                verticalAlignment = Alignment.CenterVertically
                            ) {
                                Column(modifier = Modifier.weight(1f)) {
                                    Text(p.folderName, fontSize = 12.sp, fontWeight = FontWeight.Medium)
                                    Text("${p.lastFileCount}件 · ${formatBytes(p.lastTotalBytes)}", fontSize = 11.sp, color = Color(0xFF64748B))
                                }
                                Row {
                                    TextButton(onClick = { engine.restoreProfile(p) }) {
                                        Text("復元", fontSize = 12.sp)
                                    }
                                    TextButton(onClick = { engine.deleteProfile(p.id) }) {
                                        Text("削除", fontSize = 12.sp, color = Color(0xFFDC2626))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Section 3: Diff Options & Transfer Actions
        item {
            Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
                Column(
                    modifier = Modifier.padding(14.dp),
                    verticalArrangement = Arrangement.spacedBy(8.dp)
                ) {
                    Text("3. 差分確認とバックアップ制御", fontWeight = FontWeight.Bold, fontSize = 14.sp)

                    OptionSwitchRow(
                        label = "送信元で削除されたファイルを宛先からも削除",
                        checked = state.options.deleteRemoved,
                        enabled = !state.isBusy,
                        onCheckedChange = { engine.updateOptions(state.options.copy(deleteRemoved = it)) }
                    )
                    OptionSwitchRow(
                        label = "日時不一致時に SHA-256 で同一性確認",
                        checked = state.options.verifyHashOnMtimeMismatch,
                        enabled = !state.isBusy,
                        onCheckedChange = { engine.updateOptions(state.options.copy(verifyHashOnMtimeMismatch = it)) }
                    )
                    OptionSwitchRow(
                        label = "隠しファイル (.始まり) を除外",
                        checked = state.options.skipHiddenFiles,
                        enabled = !state.isBusy,
                        onCheckedChange = { engine.updateOptions(state.options.copy(skipHiddenFiles = it)) }
                    )

                    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                        OutlinedButton(
                            onClick = { engine.previewDiff() },
                            enabled = state.sessionId != null && state.scanDone && !state.isBusy,
                            modifier = Modifier.weight(1f)
                        ) {
                            Text("差分確認", fontSize = 12.sp)
                        }
                        if (state.isBusy) {
                            Button(
                                onClick = { engine.cancelSync() },
                                colors = ButtonDefaults.buttonColors(containerColor = Color(0xFFDC2626)),
                                modifier = Modifier.weight(1f)
                            ) {
                                Text("同期中止", fontSize = 12.sp)
                            }
                        } else {
                            Button(
                                onClick = { engine.startSync(manual = true) },
                                enabled = state.sessionId != null && state.scanDone && (state.partnerPeer?.ready == true),
                                modifier = Modifier.weight(1f)
                            ) {
                                Text("同期・転送開始", fontSize = 12.sp)
                            }
                        }
                    }

                    state.diffSummary?.let { diff ->
                        HorizontalDivider()
                        Text(
                            "差分サマリー: 新規 ${diff.newCount} · 更新 ${diff.updatedCount} · スキップ ${diff.unchangedCount} · 削除 ${diff.deletedCount}",
                            fontSize = 12.sp,
                            fontWeight = FontWeight.SemiBold,
                            color = Color(0xFF1E293B)
                        )
                        Text(
                            "転送予定: ${diff.transferFileCount}件 (${formatBytes(diff.bytesToTransfer)}) / 節約: ${formatBytes(diff.bytesSaved)}",
                            fontSize = 11.sp,
                            color = Color(0xFF475569)
                        )
                        for (item in diff.items.filter { it.status != DiffStatus.UNCHANGED }.take(12)) {
                            Row(
                                modifier = Modifier.fillMaxWidth(),
                                horizontalArrangement = Arrangement.SpaceBetween
                            ) {
                                Text(
                                    item.relativePath,
                                    fontSize = 11.sp,
                                    fontFamily = FontFamily.Monospace,
                                    maxLines = 1,
                                    overflow = TextOverflow.Ellipsis,
                                    modifier = Modifier.weight(1f)
                                )
                                Spacer(Modifier.width(8.dp))
                                Text(item.status.labelJa, fontSize = 11.sp, color = Color(0xFF2563EB))
                            }
                        }
                    }
                }
            }
        }

        // Section 4: Dual-Pane Folder Explorer (In-Memory Tree)
        item {
            DualPaneFolderCard(engine, state)
        }

        item { Spacer(Modifier.height(24.dp)) }
    }
}

@Composable
private fun PipelineDashboardCard(
    state: SyncUiState,
    onRequestBatteryExemption: () -> Unit,
    onRequestAllFilesAccess: () -> Unit
) {
    Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically
            ) {
                Text("状態: ${state.phase}", fontWeight = FontWeight.Bold, fontSize = 14.sp)
                Text(
                    "${state.completedFiles} / ${state.totalFilesToCopy} 件",
                    fontFamily = FontFamily.Monospace,
                    fontSize = 12.sp,
                    color = Color(0xFF1E293B)
                )
            }

            val fraction = if (state.totalBytesToCopy > 0L) {
                (state.transferredBytes.toFloat() / state.totalBytesToCopy.toFloat()).coerceIn(0f, 1f)
            } else 0f
            LinearProgressIndicator(progress = { fraction }, modifier = Modifier.fillMaxWidth())

            if (state.activeFilePath.isNotEmpty()) {
                Text(
                    state.activeFilePath,
                    fontSize = 11.sp,
                    fontFamily = FontFamily.Monospace,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis,
                    color = Color(0xFF475569)
                )
            }

            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text("転送: ${formatBytes(state.transferredBytes)} / ${formatBytes(state.totalBytesToCopy)}", fontSize = 11.sp)
                Text("速度: ${formatBytes(state.speedBps)}/s", fontSize = 11.sp, fontWeight = FontWeight.SemiBold)
            }

            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                Text(
                    text = "I/O: ${state.ioMode?.labelJa ?: if (state.hasAllFilesAccess) "POSIX 直接I/O (待機)" else "SAF Binder (待機)"}",
                    fontSize = 10.sp,
                    color = if (state.hasAllFilesAccess) Color(0xFF047857) else Color(0xFF475569)
                )
                Text(
                    text = "DirectBuffer再利用: ${state.bufferHitRatePct}%",
                    fontSize = 10.sp,
                    fontFamily = FontFamily.Monospace,
                    color = Color(0xFF2563EB)
                )
            }

            Text(
                text = if (state.role == DeviceRole.RECEIVER) {
                    "DirectBuffer 書込キュー: ${formatBytes(state.bufferUsedBytes)} / ${formatBytes(state.bufferCapacityBytes)}" +
                        if (state.writePaused) " (排出待機中)" else ""
                } else {
                    "DirectBuffer 読込キュー: ${formatBytes(state.readQueueBytes)} / 48MB" +
                        if (state.writePaused) " (受信側排出待機中)" else ""
                },
                fontSize = 11.sp,
                color = Color(0xFF475569)
            )

            if (state.laneSnapshots.isNotEmpty()) {
                Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(6.dp)) {
                    for (lane in state.laneSnapshots) {
                        Box(
                            modifier = Modifier
                                .weight(1f)
                                .background(
                                    if (!lane.open) Color(0xFFF1F5F9)
                                    else if (lane.congested) Color(0xFFFEF3C7)
                                    else Color(0xFFECFDF5),
                                    RoundedCornerShape(6.dp)
                                )
                                .padding(horizontal = 6.dp, vertical = 4.dp)
                        ) {
                            Text(
                                text = "L${lane.laneIndex + 1}: ${if (lane.open) formatBytes(lane.queueBytes) else "閉"}",
                                fontSize = 10.sp,
                                fontFamily = FontFamily.Monospace
                            )
                        }
                    }
                }
            }

            if (!state.hasAllFilesAccess && Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .background(Color(0xFFEFF6FF), RoundedCornerShape(8.dp))
                        .padding(8.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        "全ファイルアクセス許可で SAF Binder を迂回し POSIX 直接I/O で高速化",
                        fontSize = 11.sp,
                        color = Color(0xFF1E40AF),
                        modifier = Modifier.weight(1f)
                    )
                    TextButton(onClick = onRequestAllFilesAccess) {
                        Text("高速I/O有効化", fontSize = 11.sp)
                    }
                }
            }

            if (!state.batteryOptimizationIgnored) {
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .background(Color(0xFFFFFBEB), RoundedCornerShape(8.dp))
                        .padding(8.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        "長時間バックグラウンド転送のためバッテリー最適化除外を推奨",
                        fontSize = 11.sp,
                        color = Color(0xFF92400E),
                        modifier = Modifier.weight(1f)
                    )
                    TextButton(onClick = onRequestBatteryExemption) {
                        Text("設定", fontSize = 11.sp)
                    }
                }
            }
        }
    }
}

@Composable
private fun DualPaneFolderCard(engine: SyncBridgeEngine, state: SyncUiState) {
    val isSender = state.role == DeviceRole.SENDER
    val sourceFolders = if (isSender) state.localFolders else state.remoteFolders
    val destFolders = if (isSender) state.remoteFolders else state.localFolders
    val sourceTitle = if (isSender) "source (${state.folderName.ifEmpty { "未選択" }})" else "source (${state.remoteFolderName.ifEmpty { "相手待ち" }})"
    val destTitle = if (isSender) "destination (${state.remoteFolderName.ifEmpty { "相手待ち" }})" else "destination (${state.folderName.ifEmpty { "未選択" }})"

    Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
        Column(
            modifier = Modifier.padding(14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp)
        ) {
            Text("4. フォルダ構成（メモリ内ツリー）", fontWeight = FontWeight.Bold, fontSize = 14.sp)

            if (state.selectedFolderPaths.isNotEmpty()) {
                Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
                    OutlinedButton(
                        onClick = {
                            engine.previewDiff(SyncScope(state.selectedFolderPaths.toList()))
                        },
                        enabled = !state.isBusy && state.sessionId != null,
                        modifier = Modifier.weight(1f)
                    ) {
                        Text("選択差分 (${state.selectedFolderPaths.size})", fontSize = 11.sp)
                    }
                    Button(
                        onClick = {
                            engine.startSync(SyncScope(state.selectedFolderPaths.toList()), manual = true)
                        },
                        enabled = !state.isBusy && state.sessionId != null,
                        modifier = Modifier.weight(1f)
                    ) {
                        Text("選択コピー", fontSize = 11.sp)
                    }
                    TextButton(onClick = { engine.clearFolderSelection() }) {
                        Text("解除", fontSize = 11.sp)
                    }
                }
            }

            Text(sourceTitle, fontWeight = FontWeight.SemiBold, fontSize = 12.sp, color = Color(0xFF1D4ED8))
            if (sourceFolders.isEmpty()) {
                Text("フォルダ情報なし", fontSize = 11.sp, color = Color(0xFF64748B))
            } else {
                for (node in sourceFolders.take(25)) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(start = (node.depth * 10).dp),
                        verticalAlignment = Alignment.CenterVertically,
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Row(verticalAlignment = Alignment.CenterVertically, modifier = Modifier.weight(1f)) {
                            if (node.path.isNotEmpty()) {
                                Checkbox(
                                    checked = state.selectedFolderPaths.contains(node.path),
                                    onCheckedChange = { engine.toggleFolderSelection(node.path) },
                                    enabled = !state.isBusy
                                )
                            }
                            Text(
                                node.name,
                                fontSize = 12.sp,
                                maxLines = 1,
                                overflow = TextOverflow.Ellipsis
                            )
                        }
                        Text(
                            "${node.fileCount} · ${formatBytes(node.totalBytes)}",
                            fontSize = 11.sp,
                            fontFamily = FontFamily.Monospace,
                            color = Color(0xFF64748B)
                        )
                    }
                }
            }

            HorizontalDivider()
            Text(destTitle, fontWeight = FontWeight.SemiBold, fontSize = 12.sp, color = Color(0xFF047857))
            if (destFolders.isEmpty()) {
                Text("フォルダ情報なし", fontSize = 11.sp, color = Color(0xFF64748B))
            } else {
                for (node in destFolders.take(25)) {
                    Row(
                        modifier = Modifier
                            .fillMaxWidth()
                            .padding(start = (node.depth * 10).dp, top = 2.dp, bottom = 2.dp),
                        horizontalArrangement = Arrangement.SpaceBetween
                    ) {
                        Text(
                            node.name,
                            fontSize = 12.sp,
                            maxLines = 1,
                            overflow = TextOverflow.Ellipsis,
                            modifier = Modifier.weight(1f)
                        )
                        Text(
                            "${node.fileCount} · ${formatBytes(node.totalBytes)}",
                            fontSize = 11.sp,
                            fontFamily = FontFamily.Monospace,
                            color = Color(0xFF64748B)
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun OptionSwitchRow(
    label: String,
    checked: Boolean,
    enabled: Boolean,
    onCheckedChange: (Boolean) -> Unit
) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.SpaceBetween,
        verticalAlignment = Alignment.CenterVertically
    ) {
        Text(label, fontSize = 12.sp, modifier = Modifier.weight(1f))
        Switch(checked = checked, onCheckedChange = onCheckedChange, enabled = enabled)
    }
}

@Composable
private fun HistoryTab(engine: SyncBridgeEngine, state: SyncUiState) {
    val fmt = remember { SimpleDateFormat("MM/dd HH:mm", Locale.JAPAN) }
    Column(modifier = Modifier.fillMaxSize().padding(12.dp)) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = Alignment.CenterVertically
        ) {
            Text("同期履歴", fontWeight = FontWeight.Bold, fontSize = 15.sp)
            if (state.syncHistory.isNotEmpty()) {
                TextButton(onClick = { engine.clearHistory() }) {
                    Text("履歴をクリア", fontSize = 12.sp)
                }
            }
        }
        if (state.syncHistory.isEmpty()) {
            Box(modifier = Modifier.fillMaxSize(), contentAlignment = Alignment.Center) {
                Text("同期履歴はまだありません", color = Color(0xFF64748B), fontSize = 13.sp)
            }
        } else {
            LazyColumn(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                items(state.syncHistory, key = { it.id }) { rec ->
                    Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
                        Column(modifier = Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                                Text("${rec.folderName} ↔ ${rec.peerName}", fontWeight = FontWeight.SemiBold, fontSize = 13.sp)
                                Text(fmt.format(Date(rec.completedAt)), fontSize = 11.sp, color = Color(0xFF64748B))
                            }
                            Text(
                                "コピー ${rec.copiedFiles}件 / スキップ ${rec.skippedFiles}件 / 転送 ${formatBytes(rec.bytesTransferred)}",
                                fontSize = 12.sp,
                                color = Color(0xFF334155)
                            )
                            rec.errorMessage?.let {
                                Text(it, fontSize = 11.sp, color = Color(0xFFDC2626))
                            }
                        }
                    }
                }
            }
        }
    }
}

@Composable
private fun LogsTab(engine: SyncBridgeEngine, state: SyncUiState) {
    val fmt = remember { SimpleDateFormat("HH:mm:ss", Locale.JAPAN) }
    Column(modifier = Modifier.fillMaxSize().padding(12.dp)) {
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceBetween,
            verticalAlignment = Alignment.CenterVertically
        ) {
            Text("詳細ログ", fontWeight = FontWeight.Bold, fontSize = 15.sp)
            if (state.logs.isNotEmpty()) {
                TextButton(onClick = { engine.clearLogs() }) {
                    Text("クリア", fontSize = 12.sp)
                }
            }
        }
        LazyColumn(
            modifier = Modifier
                .fillMaxSize()
                .background(Color(0xFF0F172A), RoundedCornerShape(8.dp))
                .padding(10.dp),
            verticalArrangement = Arrangement.spacedBy(6.dp)
        ) {
            items(state.logs, key = { it.id }) { log ->
                val color = when (log.level) {
                    LogLevel.ERROR -> Color(0xFFFCA5A5)
                    LogLevel.WARN -> Color(0xFFFDE68A)
                    LogLevel.SUCCESS -> Color(0xFF6EE7B7)
                    LogLevel.INFO -> Color(0xFFE2E8F0)
                }
                Column {
                    Text(
                        "[${fmt.format(Date(log.timestamp))}] [${log.category}] ${log.message}",
                        color = color,
                        fontSize = 11.sp,
                        fontFamily = FontFamily.Monospace
                    )
                    log.detail?.let {
                        Text(it, color = Color(0xFF94A3B8), fontSize = 10.sp)
                    }
                }
            }
        }
    }
}

private fun formatBytes(bytes: Long): String {
    if (bytes < 1024L) return "${bytes}B"
    val kb = bytes / 1024.0
    if (kb < 1024.0) return String.format(Locale.US, "%.1fKB", kb)
    val mb = kb / 1024.0
    if (mb < 1024.0) return String.format(Locale.US, "%.1fMB", mb)
    val gb = mb / 1024.0
    return String.format(Locale.US, "%.2fGB", gb)
}
