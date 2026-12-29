package com.syncbridge.nativeapp.p2p

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.net.wifi.WifiManager
import android.util.Base64
import com.syncbridge.nativeapp.pipeline.DataLaneManager
import com.syncbridge.nativeapp.pipeline.HostDataLaneBridge
import com.syncbridge.nativeapp.pipeline.LaneStatusSnapshot
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.PeerInfo
import com.syncbridge.nativeapp.protocol.PeerTransport
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.ServerSocket
import java.net.Socket
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Pure-Kotlin LAN P2P discovery & direct 2-lane shared WebSocket transport for SyncBridge Native:
 * - Zero new Gradle dependencies.
 * - Combines Android NsdManager (_syncbridge._tcp.) + UDP Broadcast/Multicast (port 48915)
 *   for reliable peer discovery on local Wi-Fi / hotspot networks without any relay server.
 * - Runs an embedded RFC 6455 WebSocket server supporting /ws (control JSON) and
 *   /ws-data?lane=0..1 (shared binary transfer lanes).
 */
class P2pLanNode(
    private val appContext: Context,
    private val deviceId: String,
    private val onPeersChanged: (List<PeerInfo>) -> Unit,
    private val onHostControlMessage: (connId: String, jsonText: String) -> Unit,
    private val onHostControlClosed: (connId: String) -> Unit,
    private val onHostDataBinary: (laneIndex: Int, payload: ByteArray) -> Unit,
    private val onLog: (String) -> Unit
) {
    companion object {
        const val UDP_DISCOVERY_PORT = 48915
        const val MULTICAST_GROUP = "239.255.77.77"
        const val NSD_SERVICE_TYPE = "_syncbridge._tcp."
        const val BEACON_MAGIC = "SB_P2P_V1"
        const val PEER_TTL_MS = 10_500L
        const val LANE_COUNT = 2
        private const val WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    }

    data class SelfBeaconState(
        val role: DeviceRole,
        val deviceName: String,
        val folderName: String,
        val ready: Boolean,
        val fileCount: Int,
        val totalBytes: Long,
        val busy: Boolean
    )

    private data class DiscoveredLanEntry(
        val peer: PeerInfo,
        val lastSeenAt: Long
    )

    private class WsServerConnection(
        val id: String,
        val socket: Socket,
        private val out: OutputStream
    ) {
        private val writeLock = Any()
        private val closed = AtomicBoolean(false)
        val sentBytes = AtomicLong(0L)
        val inFlightBytes = AtomicLong(0L)
        private val winStartMs = AtomicLong(System.currentTimeMillis())
        private val winBytes = AtomicLong(0L)
        private val currentBps = AtomicLong(0L)
        private val lastSendAtMs = AtomicLong(0L)

        fun isOpen(): Boolean = !closed.get() && !socket.isClosed

        fun currentBytesPerSec(): Long {
            val now = System.currentTimeMillis()
            val last = lastSendAtMs.get()
            return if (isOpen() && last > 0L && now - last <= 1800L) currentBps.get() else 0L
        }

        fun sendText(text: String): Boolean =
            sendFrame(0x1, text.toByteArray(Charsets.UTF_8))

        fun sendBinary(payload: ByteArray): Boolean =
            sendFrame(0x2, payload)

        fun sendPong(payload: ByteArray) {
            sendFrame(0xA, payload)
        }

        private fun sendFrame(opcode: Int, payload: ByteArray): Boolean {
            if (!isOpen()) return false
            val len = payload.size
            if (opcode == 0x2 && len > 0) {
                inFlightBytes.addAndGet(len.toLong())
            }
            return try {
                synchronized(writeLock) {
                    if (!isOpen()) return@synchronized false
                    try {
                        val header = when {
                            len < 126 -> byteArrayOf(
                                (0x80 or opcode).toByte(),
                                len.toByte()
                            )
                            len <= 65535 -> byteArrayOf(
                                (0x80 or opcode).toByte(),
                                126.toByte(),
                                ((len ushr 8) and 0xFF).toByte(),
                                (len and 0xFF).toByte()
                            )
                            else -> {
                                val b = ByteArray(10)
                                b[0] = (0x80 or opcode).toByte()
                                b[1] = 127.toByte()
                                ByteBuffer.wrap(b, 2, 8).order(ByteOrder.BIG_ENDIAN).putLong(len.toLong())
                                b
                            }
                        }
                        out.write(header)
                        if (len > 0) {
                            out.write(payload)
                        }
                        out.flush()
                        if (opcode == 0x2 && len > 0) {
                            sentBytes.addAndGet(len.toLong())
                            val now = System.currentTimeMillis()
                            lastSendAtMs.set(now)
                            val wb = winBytes.addAndGet(len.toLong())
                            val elapsed = (now - winStartMs.get()).coerceAtLeast(120L)
                            currentBps.set((wb * 1000L) / elapsed)
                            if (elapsed >= 2000L) {
                                winStartMs.set(now)
                                winBytes.set(0L)
                            }
                        }
                        true
                    } catch (_: Throwable) {
                        close()
                        false
                    }
                }
            } finally {
                if (opcode == 0x2 && len > 0) {
                    inFlightBytes.addAndGet(-len.toLong())
                }
            }
        }

        fun close() {
            if (!closed.compareAndSet(false, true)) return
            try {
                synchronized(writeLock) {
                    try {
                        out.write(byteArrayOf(0x88.toByte(), 0x00))
                        out.flush()
                    } catch (_: Throwable) {
                    }
                }
            } finally {
                try {
                    socket.close()
                } catch (_: Throwable) {
                }
            }
        }
    }

    private val running = AtomicBoolean(false)
    private val selfPeerId = "p2p:$deviceId"

    @Volatile
    private var selfState = SelfBeaconState(
        role = DeviceRole.RECEIVER,
        deviceName = "Android-Native",
        folderName = "",
        ready = false,
        fileCount = 0,
        totalBytes = 0L,
        busy = false
    )

    @Volatile
    var listeningPort: Int = 0
        private set

    private var serverSocket: ServerSocket? = null
    private var udpSocket: DatagramSocket? = null
    private var multicastLock: WifiManager.MulticastLock? = null
    private var nsdManager: NsdManager? = null
    private var nsdRegListener: NsdManager.RegistrationListener? = null
    private var nsdDiscoveryListener: NsdManager.DiscoveryListener? = null
    private var nsdRegisteredName: String? = null

    private val ioExecutor = Executors.newCachedThreadPool { r ->
        Thread(r, "SyncBridge-P2pIo").apply { isDaemon = true }
    }
    private val hostWriteExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-P2pHostTx").apply { isDaemon = true }
    }
    private val scheduler = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "SyncBridge-P2pTimer").apply { isDaemon = true }
    }
    private var beaconTask: ScheduledFuture<*>? = null

    @Volatile
    private var cachedLocalIp: String? = null

    private val discoveredMap = ConcurrentHashMap<String, DiscoveredLanEntry>()
    private val controlClients = ConcurrentHashMap<String, WsServerConnection>()
    private val hostDataLanes = arrayOfNulls<WsServerConnection>(LANE_COUNT)
    private val laneLock = Any()

    val hostDataLaneBridge: HostDataLaneBridge = object : HostDataLaneBridge {
        override fun openLaneCount(): Int = synchronized(laneLock) {
            hostDataLanes.count { it?.isOpen() == true }
        }

        override fun getLaneSnapshots(): List<LaneStatusSnapshot> = synchronized(laneLock) {
            (0 until LANE_COUNT).map { idx ->
                val conn = hostDataLanes[idx]
                val q = conn?.inFlightBytes?.get()?.coerceAtLeast(0L) ?: 0L
                LaneStatusSnapshot(
                    laneIndex = idx,
                    open = conn?.isOpen() == true,
                    queueBytes = q,
                    totalSentBytes = conn?.sentBytes?.get() ?: 0L,
                    congested = q >= DataLaneManager.HIGH_WATER_PER_LANE,
                    bytesPerSec = conn?.currentBytesPerSec() ?: 0L,
                    capacityBytes = DataLaneManager.HIGH_WATER_PER_LANE
                )
            }
        }

        override fun sendOnBestLane(payload: ByteArray, preferredLane: Int): Boolean {
            for (offset in 0 until LANE_COUNT) {
                val idx = (preferredLane + offset) % LANE_COUNT
                val conn = synchronized(laneLock) { hostDataLanes[idx] }
                if (conn != null && conn.isOpen() && conn.sendBinary(payload)) {
                    return true
                }
            }
            return false
        }

        override fun disconnectLanes() {
            synchronized(laneLock) {
                for (i in 0 until LANE_COUNT) {
                    hostDataLanes[i]?.close()
                    hostDataLanes[i] = null
                }
            }
        }
    }

    fun start(initial: SelfBeaconState) {
        selfState = initial
        if (!running.compareAndSet(false, true)) {
            refreshDiscovery()
            return
        }

        acquireMulticastLock()
        startEmbeddedWsServer()
        startUdpDiscovery()
        startNsdDiscovery()

        ioExecutor.execute { refreshCachedLocalIp() }
        beaconTask = scheduler.scheduleAtFixedRate({
            if (!running.get()) return@scheduleAtFixedRate
            try {
                refreshCachedLocalIp()
                sendUdpAnnounce("announce")
                pruneExpiredPeers()
            } catch (_: Throwable) {
            }
        }, 200L, 2500L, TimeUnit.MILLISECONDS)
    }

    fun updateSelfState(next: SelfBeaconState) {
        selfState = next
        if (running.get()) {
            ioExecutor.execute {
                try {
                    sendUdpAnnounce("announce")
                } catch (_: Throwable) {
                }
            }
        }
    }

    fun refreshDiscovery() {
        if (!running.get()) return
        ioExecutor.execute {
            try {
                refreshCachedLocalIp()
                sendUdpAnnounce("announce")
                sendUdpProbe()
            } catch (_: Throwable) {
            }
        }
    }

    fun sendHostControlJson(connId: String?, obj: JSONObject): Boolean {
        if (connId.isNullOrEmpty() || !running.get() || hostWriteExecutor.isShutdown) return false
        val text = obj.toString()
        val conn = controlClients[connId] ?: return false
        if (!conn.isOpen()) return false
        try {
            hostWriteExecutor.execute {
                try {
                    val target = controlClients[connId]
                    if (target != null && target.isOpen()) {
                        target.sendText(text)
                    }
                } catch (_: Throwable) {
                }
            }
        } catch (_: Throwable) {
            return false
        }
        return true
    }

    fun closeHostControlConnection(connId: String?) {
        if (connId.isNullOrEmpty()) return
        val removed = controlClients.remove(connId) ?: return
        if (hostWriteExecutor.isShutdown) {
            try { removed.close() } catch (_: Throwable) {}
            return
        }
        try {
            hostWriteExecutor.execute {
                try {
                    removed.close()
                } catch (_: Throwable) {
                }
            }
        } catch (_: Throwable) {
            try { removed.close() } catch (_: Throwable) {}
        }
    }

    fun getLocalIpv4Address(): String? = cachedLocalIp ?: refreshCachedLocalIp()

    private fun refreshCachedLocalIp(): String? {
        val ip = try {
            val interfaces = NetworkInterface.getNetworkInterfaces()
            var fallback: String? = null
            if (interfaces != null) {
                for (nif in interfaces) {
                    if (!nif.isUp || nif.isLoopback || nif.isVirtual) continue
                    val addrs = nif.inetAddresses
                    while (addrs.hasMoreElements()) {
                        val addr = addrs.nextElement()
                        if (addr is Inet4Address && !addr.isLoopbackAddress) {
                            val hostIp = addr.hostAddress ?: continue
                            if (addr.isSiteLocalAddress) {
                                cachedLocalIp = hostIp
                                return hostIp
                            }
                            if (fallback == null) fallback = hostIp
                        }
                    }
                }
            }
            fallback
        } catch (_: Throwable) {
            null
        }
        cachedLocalIp = ip
        return ip
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return
        beaconTask?.cancel(true)
        beaconTask = null

        val udpRef = udpSocket
        udpSocket = null
        ioExecutor.execute {
            try {
                if (udpRef != null && !udpRef.isClosed && listeningPort > 0) {
                    val payload = JSONObject().apply {
                        put("magic", BEACON_MAGIC)
                        put("type", "bye")
                        put("peerId", selfPeerId)
                        put("deviceId", deviceId)
                    }.toString().toByteArray(Charsets.UTF_8)
                    broadcastUdpBytes(udpRef, payload)
                }
            } catch (_: Throwable) {
            } finally {
                try {
                    udpRef?.close()
                } catch (_: Throwable) {
                }
            }
        }

        stopNsd()

        hostWriteExecutor.execute {
            hostDataLaneBridge.disconnectLanes()
            for (c in controlClients.values) {
                try {
                    c.close()
                } catch (_: Throwable) {
                }
            }
            controlClients.clear()
        }

        try {
            serverSocket?.close()
        } catch (_: Throwable) {
        }
        serverSocket = null

        try {
            if (multicastLock?.isHeld == true) {
                multicastLock?.release()
            }
        } catch (_: Throwable) {
        }
        multicastLock = null
        discoveredMap.clear()
        onPeersChanged(emptyList())
    }

    fun shutdown() {
        stop()
        scheduler.shutdownNow()
        hostWriteExecutor.shutdown()
        ioExecutor.shutdownNow()
    }

    private fun acquireMulticastLock() {
        try {
            val wifi = appContext.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            val lock = wifi?.createMulticastLock("SyncBridgeP2pLock")?.apply {
                setReferenceCounted(false)
                acquire()
            }
            multicastLock = lock
        } catch (_: Throwable) {
        }
    }

    private fun startEmbeddedWsServer() {
        try {
            val ss = ServerSocket(0)
            serverSocket = ss
            listeningPort = ss.localPort
            onLog("P2P 直接受信サーバー起動 (port=$listeningPort)")
            ioExecutor.execute {
                while (running.get() && !ss.isClosed) {
                    try {
                        val client = ss.accept()
                        client.tcpNoDelay = true
                        try {
                            client.receiveBufferSize = 2 * 1024 * 1024
                            client.sendBufferSize = 2 * 1024 * 1024
                        } catch (_: Throwable) {
                        }
                        ioExecutor.execute { handleIncomingSocket(client) }
                    } catch (_: Throwable) {
                        if (!running.get() || ss.isClosed) break
                    }
                }
            }
        } catch (t: Throwable) {
            onLog("P2P サーバー起動エラー: ${t.message}")
        }
    }

    private fun handleIncomingSocket(socket: Socket) {
        try {
            val input = BufferedInputStream(socket.getInputStream(), 128 * 1024)
            val output = socket.getOutputStream()

            val headers = readHttpRequestHeaders(input) ?: run {
                socket.close()
                return
            }
            val requestLine = headers.firstOrNull() ?: run {
                socket.close()
                return
            }
            val parts = requestLine.split(' ')
            if (parts.size < 2) {
                socket.close()
                return
            }
            val targetPath = parts[1]
            var wsKey: String? = null
            for (i in 1 until headers.size) {
                val line = headers[i]
                val colon = line.indexOf(':')
                if (colon > 0) {
                    val name = line.substring(0, colon).trim().lowercase()
                    val value = line.substring(colon + 1).trim()
                    if (name == "sec-websocket-key") {
                        wsKey = value
                    }
                }
            }
            if (wsKey.isNullOrEmpty()) {
                output.write("HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n".toByteArray())
                output.flush()
                socket.close()
                return
            }

            val acceptHash = MessageDigest.getInstance("SHA-1")
                .digest((wsKey + WS_GUID).toByteArray(Charsets.UTF_8))
            val acceptKey = Base64.encodeToString(acceptHash, Base64.NO_WRAP)

            val response = buildString {
                append("HTTP/1.1 101 Switching Protocols\r\n")
                append("Upgrade: websocket\r\n")
                append("Connection: Upgrade\r\n")
                append("Sec-WebSocket-Accept: ").append(acceptKey).append("\r\n\r\n")
            }
            output.write(response.toByteArray(Charsets.US_ASCII))
            output.flush()

            val isDataLane = targetPath.startsWith("/ws-data")
            val laneIdx = parseQueryInt(targetPath, "lane", 0).coerceIn(0, LANE_COUNT - 1)
            val connId = UUID.randomUUID().toString()
            val conn = WsServerConnection(connId, socket, output)

            if (isDataLane) {
                synchronized(laneLock) {
                    hostDataLanes[laneIdx]?.close()
                    hostDataLanes[laneIdx] = conn
                }
                readWebSocketLoop(input, conn, isDataLane = true, laneIdx = laneIdx)
                synchronized(laneLock) {
                    if (hostDataLanes[laneIdx] === conn) {
                        hostDataLanes[laneIdx] = null
                    }
                }
            } else {
                controlClients[connId] = conn
                readWebSocketLoop(input, conn, isDataLane = false, laneIdx = 0)
                if (controlClients.remove(connId) != null) {
                    onHostControlClosed(connId)
                }
            }
        } catch (t: Throwable) {
            if (running.get() && t !is EOFException) {
                onLog("P2Pソケット受信エラー: ${t.javaClass.simpleName}: ${t.message ?: "unknown"}")
            }
            try {
                socket.close()
            } catch (_: Throwable) {
            }
        }
    }

    private fun readHttpRequestHeaders(input: InputStream): List<String>? {
        val lines = ArrayList<String>()
        val cur = ByteArrayOutputStream(256)
        var totalBytes = 0
        while (totalBytes < 16_384) {
            val b = input.read()
            if (b == -1) return null
            totalBytes++
            if (b == '\n'.code) {
                val raw = cur.toByteArray()
                cur.reset()
                val line = String(raw, Charsets.UTF_8).trimEnd('\r')
                if (line.isEmpty()) {
                    return if (lines.isEmpty()) null else lines
                }
                lines.add(line)
            } else {
                cur.write(b)
            }
        }
        return null
    }

    private fun readWebSocketLoop(
        input: InputStream,
        conn: WsServerConnection,
        isDataLane: Boolean,
        laneIdx: Int
    ) {
        var fragOpcode = -1
        var fragBuffer: ByteArrayOutputStream? = null

        try {
            while (running.get() && conn.isOpen()) {
                val b0 = input.read()
                if (b0 == -1) break
                val b1 = input.read()
                if (b1 == -1) break

                val fin = (b0 and 0x80) != 0
                val opcode = b0 and 0x0F
                val masked = (b1 and 0x80) != 0
                var payloadLen = (b1 and 0x7F).toLong()

                if (payloadLen == 126L) {
                    val hi = input.read()
                    val lo = input.read()
                    if (hi == -1 || lo == -1) break
                    payloadLen = ((hi shl 8) or lo).toLong()
                } else if (payloadLen == 127L) {
                    val lenBytes = readExact(input, 8)
                    payloadLen = ByteBuffer.wrap(lenBytes).order(ByteOrder.BIG_ENDIAN).long
                }

                if (payloadLen < 0 || payloadLen > 128L * 1024L * 1024L) {
                    onLog("P2P不正フレーム長検出 (len=$payloadLen, lane=$laneIdx)")
                    break
                }

                val maskKey = if (masked) readExact(input, 4) else null
                val payload = readExact(input, payloadLen.toInt())
                if (maskKey != null) {
                    for (i in payload.indices) {
                        payload[i] = (payload[i].toInt() xor maskKey[i and 3].toInt()).toByte()
                    }
                }

                when (opcode) {
                    0x8 -> break // Close
                    0x9 -> conn.sendPong(payload) // Ping
                    0xA -> Unit // Pong
                    0x0 -> { // Continuation
                        val buf = fragBuffer
                        if (buf != null) {
                            buf.write(payload)
                            if (fin) {
                                val full = buf.toByteArray()
                                val op = fragOpcode
                                fragOpcode = -1
                                fragBuffer = null
                                dispatchWsMessage(conn.id, isDataLane, laneIdx, op, full)
                            }
                        }
                    }
                    0x1, 0x2 -> {
                        if (fin) {
                            dispatchWsMessage(conn.id, isDataLane, laneIdx, opcode, payload)
                        } else {
                            fragOpcode = opcode
                            fragBuffer = ByteArrayOutputStream(payload.size.coerceAtLeast(1024)).apply {
                                write(payload)
                            }
                        }
                    }
                }
            }
        } catch (t: Throwable) {
            if (running.get() && conn.isOpen() && t !is EOFException) {
                onLog("P2P WebSocket受信例外 (${if (isDataLane) "data-$laneIdx" else "ctrl"}): ${t.javaClass.simpleName}: ${t.message ?: "unknown"}")
            }
        } finally {
            conn.close()
        }
    }

    private fun dispatchWsMessage(
        connId: String,
        isDataLane: Boolean,
        laneIdx: Int,
        opcode: Int,
        payload: ByteArray
    ) {
        try {
            if (opcode == 0x2 || isDataLane) {
                onHostDataBinary(laneIdx, payload)
            } else if (opcode == 0x1) {
                onHostControlMessage(connId, String(payload, Charsets.UTF_8))
            }
        } catch (t: Throwable) {
            onLog("P2Pメッセージ処理例外 (${if (isDataLane) "data-$laneIdx" else "ctrl"}): ${t.javaClass.simpleName}: ${t.message ?: "unknown"}")
        }
    }

    private fun readExact(input: InputStream, count: Int): ByteArray {
        if (count == 0) return ByteArray(0)
        val out = ByteArray(count)
        var offset = 0
        while (offset < count) {
            val n = input.read(out, offset, count - offset)
            if (n < 0) throw EOFException("Unexpected EOF")
            offset += n
        }
        return out
    }

    private fun parseQueryInt(url: String, key: String, defaultVal: Int): Int {
        val qIdx = url.indexOf('?')
        if (qIdx < 0) return defaultVal
        val query = url.substring(qIdx + 1)
        for (pair in query.split('&')) {
            val eq = pair.indexOf('=')
            if (eq > 0 && pair.substring(0, eq) == key) {
                return pair.substring(eq + 1).toIntOrNull() ?: defaultVal
            }
        }
        return defaultVal
    }

    private fun startUdpDiscovery() {
        try {
            val sock = DatagramSocket(null).apply {
                reuseAddress = true
                broadcast = true
                soTimeout = 2000
                bind(InetSocketAddress(UDP_DISCOVERY_PORT))
            }
            udpSocket = sock
            ioExecutor.execute {
                val buf = ByteArray(4096)
                while (running.get() && !sock.isClosed) {
                    try {
                        val packet = DatagramPacket(buf, buf.size)
                        sock.receive(packet)
                        val senderIp = cleanIpAddress(packet.address?.hostAddress)
                        val raw = String(packet.data, 0, packet.length, Charsets.UTF_8)
                        handleUdpPacket(raw, senderIp)
                    } catch (_: java.net.SocketTimeoutException) {
                    } catch (_: Throwable) {
                        if (!running.get() || sock.isClosed) break
                    }
                }
            }
        } catch (t: Throwable) {
            onLog("P2P UDP探索ソケット開始警告: ${t.message}")
        }
    }

    private fun handleUdpPacket(raw: String, packetIp: String?) {
        val obj = try { JSONObject(raw) } catch (_: Throwable) { return }
        if (obj.optString("magic") != BEACON_MAGIC) return
        val incomingDeviceId = obj.optString("deviceId", "")
        val incomingPeerId = obj.optString("peerId", "")
        if (incomingDeviceId == deviceId || incomingPeerId == selfPeerId) return

        when (obj.optString("type")) {
            "probe" -> {
                ioExecutor.execute {
                    try {
                        sendUdpAnnounce("announce")
                    } catch (_: Throwable) {
                    }
                }
            }
            "bye" -> {
                if (incomingPeerId.isNotEmpty() && discoveredMap.remove(incomingPeerId) != null) {
                    emitPeers()
                }
            }
            "announce" -> {
                val port = obj.optInt("wsPort", 0)
                val advertisedHost = cleanIpAddress(obj.optString("host", ""))
                val host = packetIp ?: advertisedHost
                if (host.isNullOrEmpty() || port !in 1..65535) return

                val peer = PeerInfo(
                    id = incomingPeerId.ifEmpty { "p2p:$incomingDeviceId" },
                    deviceId = incomingDeviceId.ifEmpty { null },
                    role = DeviceRole.fromWire(obj.optString("role", "sender")),
                    deviceName = obj.optString("deviceName", "Android"),
                    folderName = obj.optString("folderName", "").takeIf { it.isNotEmpty() },
                    storageMode = obj.optString("storageMode", "saf-native"),
                    ready = obj.optBoolean("ready", false),
                    fileCount = if (obj.has("fileCount")) obj.optInt("fileCount", 0) else null,
                    totalBytes = if (obj.has("totalBytes")) obj.optLong("totalBytes", 0L) else null,
                    busy = obj.optBoolean("busy", false),
                    transport = PeerTransport.P2P_LAN,
                    host = host,
                    port = port
                )
                discoveredMap[peer.id] = DiscoveredLanEntry(peer, System.currentTimeMillis())
                emitPeers()
            }
        }
    }

    private fun sendUdpAnnounce(kind: String) {
        val sock = udpSocket ?: return
        if (sock.isClosed || listeningPort <= 0) return
        val s = selfState
        val payload = JSONObject().apply {
            put("magic", BEACON_MAGIC)
            put("type", kind)
            put("peerId", selfPeerId)
            put("deviceId", deviceId)
            put("role", s.role.wireValue)
            put("deviceName", s.deviceName)
            put("folderName", s.folderName)
            put("storageMode", "saf-native")
            put("ready", s.ready)
            put("fileCount", s.fileCount)
            put("totalBytes", s.totalBytes)
            put("busy", s.busy)
            put("wsPort", listeningPort)
            getLocalIpv4Address()?.let { put("host", it) }
        }.toString().toByteArray(Charsets.UTF_8)
        broadcastUdpBytes(sock, payload)
    }

    private fun sendUdpProbe() {
        val sock = udpSocket ?: return
        if (sock.isClosed) return
        val payload = JSONObject().apply {
            put("magic", BEACON_MAGIC)
            put("type", "probe")
            put("peerId", selfPeerId)
            put("deviceId", deviceId)
        }.toString().toByteArray(Charsets.UTF_8)
        broadcastUdpBytes(sock, payload)
    }

    private fun broadcastUdpBytes(sock: DatagramSocket, bytes: ByteArray) {
        val targets = LinkedHashSet<InetAddress>()
        try {
            targets.add(InetAddress.getByName("255.255.255.255"))
            targets.add(InetAddress.getByName(MULTICAST_GROUP))
            val nifs = NetworkInterface.getNetworkInterfaces()
            while (nifs != null && nifs.hasMoreElements()) {
                val nif = nifs.nextElement()
                if (!nif.isUp || nif.isLoopback) continue
                for (ifAddr in nif.interfaceAddresses) {
                    ifAddr.broadcast?.let { targets.add(it) }
                }
            }
        } catch (_: Throwable) {
        }
        for (addr in targets) {
            try {
                sock.send(DatagramPacket(bytes, bytes.size, addr, UDP_DISCOVERY_PORT))
            } catch (_: Throwable) {
            }
        }
    }

    @Suppress("DEPRECATION")
    private fun startNsdDiscovery() {
        try {
            val manager = appContext.getSystemService(Context.NSD_SERVICE) as? NsdManager ?: return
            nsdManager = manager

            if (listeningPort > 0) {
                val serviceInfo = NsdServiceInfo().apply {
                    serviceName = "SyncBridge-${deviceId.take(6)}"
                    serviceType = NSD_SERVICE_TYPE
                    port = listeningPort
                    setAttribute("peerId", selfPeerId)
                    setAttribute("deviceId", deviceId)
                    setAttribute("deviceName", selfState.deviceName)
                    setAttribute("role", selfState.role.wireValue)
                    setAttribute("wsPort", listeningPort.toString())
                }
                val regListener = object : NsdManager.RegistrationListener {
                    override fun onServiceRegistered(info: NsdServiceInfo) {
                        nsdRegisteredName = info.serviceName
                    }

                    override fun onRegistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {
                    }

                    override fun onServiceUnregistered(arg0: NsdServiceInfo) {
                    }

                    override fun onUnregistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {
                    }
                }
                nsdRegListener = regListener
                manager.registerService(serviceInfo, NsdManager.PROTOCOL_DNS_SD, regListener)
            }

            val discListener = object : NsdManager.DiscoveryListener {
                override fun onDiscoveryStarted(regType: String) {}
                override fun onDiscoveryStopped(serviceType: String) {}
                override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {}
                override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {}

                override fun onServiceFound(service: NsdServiceInfo) {
                    if (service.serviceType != NSD_SERVICE_TYPE && !service.serviceType.contains("_syncbridge")) {
                        return
                    }
                    if (nsdRegisteredName != null && service.serviceName == nsdRegisteredName) {
                        return
                    }
                    try {
                        manager.resolveService(service, object : NsdManager.ResolveListener {
                            override fun onResolveFailed(serviceInfo: NsdServiceInfo, errorCode: Int) {}

                            override fun onServiceResolved(resolved: NsdServiceInfo) {
                                try {
                                    val attrs = resolved.attributes ?: emptyMap()
                                    val remoteDeviceId = attrs["deviceId"]?.let { String(it, Charsets.UTF_8) } ?: ""
                                    if (remoteDeviceId == deviceId) return
                                    val remotePeerId = attrs["peerId"]?.let { String(it, Charsets.UTF_8) }
                                        ?.takeIf { it.isNotEmpty() }
                                        ?: "p2p:${remoteDeviceId.ifEmpty { resolved.serviceName }}"
                                    val host = cleanIpAddress(resolved.host?.hostAddress) ?: return
                                    val port = resolved.port
                                    if (port <= 0) return

                                    val name = attrs["deviceName"]?.let { String(it, Charsets.UTF_8) }
                                        ?: resolved.serviceName
                                    val role = DeviceRole.fromWire(
                                        attrs["role"]?.let { String(it, Charsets.UTF_8) }
                                    )

                                    val existing = discoveredMap[remotePeerId]?.peer
                                    val peer = PeerInfo(
                                        id = remotePeerId,
                                        deviceId = remoteDeviceId.takeIf { it.isNotEmpty() },
                                        role = existing?.role ?: role,
                                        deviceName = existing?.deviceName ?: name,
                                        folderName = existing?.folderName,
                                        storageMode = existing?.storageMode ?: "saf-native",
                                        ready = existing?.ready ?: false,
                                        fileCount = existing?.fileCount,
                                        totalBytes = existing?.totalBytes,
                                        busy = existing?.busy ?: false,
                                        transport = PeerTransport.P2P_LAN,
                                        host = host,
                                        port = port
                                    )
                                    discoveredMap[remotePeerId] = DiscoveredLanEntry(peer, System.currentTimeMillis())
                                    emitPeers()
                                } catch (_: Throwable) {
                                }
                            }
                        })
                    } catch (_: Throwable) {
                    }
                }

                override fun onServiceLost(service: NsdServiceInfo) {
                    try {
                        val lostName = service.serviceName
                        var changed = false
                        for ((k, entry) in discoveredMap.entries) {
                            if (entry.peer.deviceName == lostName) {
                                discoveredMap.remove(k)
                                changed = true
                            }
                        }
                        if (changed) emitPeers()
                    } catch (_: Throwable) {
                    }
                }
            }
            nsdDiscoveryListener = discListener
            manager.discoverServices(NSD_SERVICE_TYPE, NsdManager.PROTOCOL_DNS_SD, discListener)
        } catch (t: Throwable) {
            onLog("mDNS/NSD 探索開始警告: ${t.message}")
        }
    }

    private fun stopNsd() {
        val manager = nsdManager ?: return
        nsdDiscoveryListener?.let {
            try {
                manager.stopServiceDiscovery(it)
            } catch (_: Throwable) {
            }
        }
        nsdRegListener?.let {
            try {
                manager.unregisterService(it)
            } catch (_: Throwable) {
            }
        }
        nsdDiscoveryListener = null
        nsdRegListener = null
    }

    private fun cleanIpAddress(raw: String?): String? {
        if (raw.isNullOrBlank()) return null
        val noZone = raw.substringBefore('%').trim()
        if (noZone.isEmpty() || noZone == "127.0.0.1" || noZone == "::1" || noZone == "0.0.0.0") return null
        // Reject IPv6 addresses (e.g. fe80::...) so ws://$host:$port URLs never fail with IllegalArgumentException
        if (noZone.contains(':')) return null
        return noZone
    }

    private fun pruneExpiredPeers() {
        val now = System.currentTimeMillis()
        var removed = false
        val iter = discoveredMap.entries.iterator()
        while (iter.hasNext()) {
            val e = iter.next()
            if (now - e.value.lastSeenAt > PEER_TTL_MS) {
                iter.remove()
                removed = true
            }
        }
        if (removed) emitPeers()
    }

    private fun emitPeers() {
        val sorted = discoveredMap.values
            .map { it.peer }
            .sortedBy { it.deviceName.lowercase() }
        onPeersChanged(sorted)
    }
}
