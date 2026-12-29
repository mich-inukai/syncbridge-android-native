package com.syncbridge.nativeapp.sync

import android.content.Context
import android.os.Build
import android.util.Log
import com.syncbridge.nativeapp.protocol.CoupledDeviceEntry
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.DiagnosticLogEntry
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.protocol.SavedFolderProfile
import com.syncbridge.nativeapp.protocol.StagingMode
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncRecord
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.UUID

/**
 * Local device persistence for settings, SAF folder profiles, coupled auto-connect pairs,
 * backup history, and persistent diagnostic/error logs.
 */
class LocalPersistence(private val context: Context) {
    private val prefs = context.getSharedPreferences("syncbridge_native_prefs", Context.MODE_PRIVATE)
    private val profilesFile = File(context.filesDir, "saved_profiles.json")
    private val historyFile = File(context.filesDir, "sync_history.json")
    private val coupledFile = File(context.filesDir, "coupled_devices.json")
    private val logsJsonFile = File(context.filesDir, "diagnostic_logs.json")
    private val errorLogTextFile = File(context.filesDir, "syncbridge_error.log")
    private val appConfigFile = File(context.filesDir, "syncbridge-config.json")
    private val fileLock = Any()

    companion object {
        private const val MAX_PERSISTED_UI_LOGS = 260
        private const val MAX_ERROR_LOG_FILE_BYTES = 512L * 1024L
        private const val KEEP_ERROR_LOG_TAIL_BYTES = 256 * 1024
        private const val CONFIG_FILE_NAME = "syncbridge-config.json"
    }

    fun getServerUrl(): String =
        prefs.getString(
            "server_url",
            "https://ais-dev-3k5bikc53wxhynbgsttnw3-383801105912.asia-east1.run.app"
        ) ?: "https://ais-dev-3k5bikc53wxhynbgsttnw3-383801105912.asia-east1.run.app"

    fun saveServerUrl(url: String) {
        prefs.edit().putString("server_url", url).apply()
    }

    fun getDeviceName(): String =
        prefs.getString("device_name", "${Build.MODEL}-Native") ?: "${Build.MODEL}-Native"

    fun saveDeviceName(name: String) {
        prefs.edit().putString("device_name", name).apply()
    }

    fun getRole(): DeviceRole =
        DeviceRole.fromWire(prefs.getString("role", DeviceRole.RECEIVER.wireValue))

    fun saveRole(role: DeviceRole) {
        prefs.edit().putString("role", role.wireValue).apply()
    }

    fun getDeviceId(): String {
        val existing = prefs.getString("device_id", null)
        if (!existing.isNullOrBlank()) return existing
        val created = UUID.randomUUID().toString()
        prefs.edit().putString("device_id", created).apply()
        return created
    }

    fun isAutoCoupleEnabled(): Boolean =
        prefs.getBoolean("auto_couple_enabled", true)

    fun setAutoCoupleEnabled(enabled: Boolean) {
        prefs.edit().putBoolean("auto_couple_enabled", enabled).apply()
    }

    fun isRelayEnabled(): Boolean =
        prefs.getBoolean("relay_enabled", false)

    fun setRelayEnabled(enabled: Boolean) {
        prefs.edit().putBoolean("relay_enabled", enabled).apply()
    }

    fun isStartupPermDismissed(): Boolean =
        prefs.getBoolean("startup_perm_dismissed", false)

    fun setStartupPermDismissed(dismissed: Boolean) {
        prefs.edit().putBoolean("startup_perm_dismissed", dismissed).apply()
    }

    fun getLastProfileId(role: DeviceRole): String? =
        prefs.getString("last_profile_${role.wireValue}", null)

    fun saveLastProfileId(role: DeviceRole, id: String?) {
        prefs.edit().putString("last_profile_${role.wireValue}", id).apply()
    }

    fun getLastSecondaryProfileId(): String? =
        prefs.getString("last_secondary_profile_id", null)

    fun saveLastSecondaryProfileId(id: String?) {
        prefs.edit().putString("last_secondary_profile_id", id).apply()
    }

    @Suppress("DEPRECATION")
    private fun resolvePublicDocumentsConfigFile(): File? {
        return try {
            val docs = android.os.Environment.getExternalStoragePublicDirectory(
                android.os.Environment.DIRECTORY_DOCUMENTS
            ) ?: return null
            File(File(docs, "SyncBridge"), CONFIG_FILE_NAME)
        } catch (_: Throwable) {
            null
        }
    }

    private fun resolveExternalAppConfigFile(): File? {
        return try {
            val dir = context.getExternalFilesDir(null) ?: return null
            File(dir, CONFIG_FILE_NAME)
        } catch (_: Throwable) {
            null
        }
    }

    fun getAppConfigFilePath(): String {
        val pub = resolvePublicDocumentsConfigFile()
        if (pub != null && pub.exists()) return pub.absolutePath
        return appConfigFile.absolutePath
    }

    fun loadAppConfigFileJson(): String = synchronized(fileLock) {
        val candidates = listOfNotNull(
            appConfigFile,
            resolveExternalAppConfigFile(),
            resolvePublicDocumentsConfigFile()
        )
        var bestJson = ""
        var bestUpdatedAt = -1L
        for (file in candidates) {
            try {
                if (!file.exists() || !file.isFile || file.length() <= 0L) continue
                val text = file.readText(Charsets.UTF_8)
                val obj = JSONObject(text)
                val updatedAt = obj.optLong("updatedAt", file.lastModified())
                if (updatedAt >= bestUpdatedAt) {
                    bestUpdatedAt = updatedAt
                    bestJson = text
                }
            } catch (_: Throwable) {
            }
        }
        bestJson
    }

    private fun writeFileAtomically(target: File, content: String): Boolean {
        return try {
            val parent = target.parentFile
            if (parent != null && !parent.exists()) {
                parent.mkdirs()
            }
            val tmp = File(parent ?: context.filesDir, "${target.name}.tmp")
            tmp.writeText(content, Charsets.UTF_8)
            if (target.exists() && !target.delete()) {
                target.writeText(content, Charsets.UTF_8)
                tmp.delete()
            } else if (!tmp.renameTo(target)) {
                target.writeText(content, Charsets.UTF_8)
                tmp.delete()
            }
            true
        } catch (_: Throwable) {
            false
        }
    }

    fun saveAppConfigFileJson(json: String): Boolean = synchronized(fileLock) {
        val normalized = try {
            val obj = JSONObject(json)
            if (!obj.has("schemaVersion")) obj.put("schemaVersion", 1)
            if (!obj.has("updatedAt")) obj.put("updatedAt", System.currentTimeMillis())
            obj.toString(2)
        } catch (_: Throwable) {
            return false
        }
        val primaryOk = writeFileAtomically(appConfigFile, normalized)
        resolveExternalAppConfigFile()?.let { writeFileAtomically(it, normalized) }
        resolvePublicDocumentsConfigFile()?.let { writeFileAtomically(it, normalized) }
        primaryOk
    }

    fun getSyncOptions(): SyncOptions = SyncOptions(
        deleteRemoved = prefs.getBoolean("opt_delete_removed", false),
        verifyHashOnMtimeMismatch = prefs.getBoolean("opt_verify_hash", true),
        skipHiddenFiles = prefs.getBoolean("opt_skip_hidden", true),
        stagingMode = StagingMode.fromWire(prefs.getString("opt_staging_mode", StagingMode.AUTO.wireValue)),
        preserveTimestamp = prefs.getBoolean("opt_preserve_timestamp", true),
        preferMediaCaptureTimestamp = prefs.getBoolean("opt_prefer_media_capture_ts", true)
    )

    fun saveSyncOptions(options: SyncOptions) {
        prefs.edit()
            .putBoolean("opt_delete_removed", options.deleteRemoved)
            .putBoolean("opt_verify_hash", options.verifyHashOnMtimeMismatch)
            .putBoolean("opt_skip_hidden", options.skipHiddenFiles)
            .putString("opt_staging_mode", options.stagingMode.wireValue)
            .putBoolean("opt_preserve_timestamp", options.preserveTimestamp)
            .putBoolean("opt_prefer_media_capture_ts", options.preferMediaCaptureTimestamp)
            .apply()
    }

    fun loadProfiles(): List<SavedFolderProfile> = synchronized(fileLock) {
        if (!profilesFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(profilesFile.readText(Charsets.UTF_8))
            buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    val lastSyncAt = o.optLong("lastSyncAt", 0L)
                    add(
                        SavedFolderProfile(
                            id = o.optString("id"),
                            role = DeviceRole.fromWire(o.optString("role")),
                            folderName = o.optString("folderName"),
                            treeUriString = o.optString("treeUriString"),
                            lastSyncAt = lastSyncAt,
                            lastFileCount = o.optInt("lastFileCount", 0),
                            lastTotalBytes = o.optLong("lastTotalBytes", 0L),
                            createdAt = o.optLong("createdAt", lastSyncAt),
                            lastPeerName = o.optString("lastPeerName", "").takeIf { it.isNotEmpty() }
                        )
                    )
                }
            }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun saveProfiles(list: List<SavedFolderProfile>) = synchronized(fileLock) {
        try {
            val arr = JSONArray()
            for (p in list) {
                arr.put(JSONObject().apply {
                    put("id", p.id)
                    put("role", p.role.wireValue)
                    put("folderName", p.folderName)
                    put("treeUriString", p.treeUriString)
                    put("lastSyncAt", p.lastSyncAt)
                    put("lastFileCount", p.lastFileCount)
                    put("lastTotalBytes", p.lastTotalBytes)
                    put("createdAt", p.createdAt)
                    if (!p.lastPeerName.isNullOrEmpty()) put("lastPeerName", p.lastPeerName)
                })
            }
            profilesFile.writeText(arr.toString(), Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun loadCoupledDevices(): List<CoupledDeviceEntry> = synchronized(fileLock) {
        if (!coupledFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(coupledFile.readText(Charsets.UTF_8))
            buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    add(
                        CoupledDeviceEntry(
                            selfDeviceName = o.optString("selfDeviceName"),
                            partnerDeviceName = o.optString("partnerDeviceName"),
                            coupledAt = o.optLong("coupledAt", 0L)
                        )
                    )
                }
            }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun saveCoupledDevices(list: List<CoupledDeviceEntry>) = synchronized(fileLock) {
        try {
            val arr = JSONArray()
            for (c in list) {
                arr.put(JSONObject().apply {
                    put("selfDeviceName", c.selfDeviceName)
                    put("partnerDeviceName", c.partnerDeviceName)
                    put("coupledAt", c.coupledAt)
                })
            }
            coupledFile.writeText(arr.toString(), Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun loadHistory(): List<SyncRecord> = synchronized(fileLock) {
        if (!historyFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(historyFile.readText(Charsets.UTF_8))
            buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    val scanned = o.optInt("totalFilesScanned", 0)
                    add(
                        SyncRecord(
                            id = o.optString("id"),
                            role = DeviceRole.fromWire(o.optString("role")),
                            folderName = o.optString("folderName"),
                            peerName = o.optString("peerName"),
                            startedAt = o.optLong("startedAt", 0L),
                            completedAt = o.optLong("completedAt", 0L),
                            totalFilesScanned = scanned,
                            candidateFiles = o.optInt("candidateFiles", scanned),
                            copiedFiles = o.optInt("copiedFiles", 0),
                            skippedFiles = o.optInt("skippedFiles", 0),
                            deletedFiles = o.optInt("deletedFiles", 0),
                            hashMismatchRetryCount = o.optInt("hashMismatchRetryCount", 0),
                            bytesTransferred = o.optLong("bytesTransferred", 0L),
                            bytesSaved = o.optLong("bytesSaved", 0L),
                            status = o.optString("status", "completed"),
                            errorMessage = o.optString("errorMessage", "").takeIf { it.isNotEmpty() }
                        )
                    )
                }
            }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun saveHistory(list: List<SyncRecord>) = synchronized(fileLock) {
        try {
            val arr = JSONArray()
            for (r in list.take(100)) {
                arr.put(JSONObject().apply {
                    put("id", r.id)
                    put("role", r.role.wireValue)
                    put("folderName", r.folderName)
                    put("peerName", r.peerName)
                    put("startedAt", r.startedAt)
                    put("completedAt", r.completedAt)
                    put("totalFilesScanned", r.totalFilesScanned)
                    put("candidateFiles", r.candidateFiles)
                    put("copiedFiles", r.copiedFiles)
                    put("skippedFiles", r.skippedFiles)
                    put("deletedFiles", r.deletedFiles)
                    put("hashMismatchRetryCount", r.hashMismatchRetryCount)
                    put("bytesTransferred", r.bytesTransferred)
                    put("bytesSaved", r.bytesSaved)
                    put("status", r.status)
                    if (!r.errorMessage.isNullOrEmpty()) put("errorMessage", r.errorMessage)
                })
            }
            historyFile.writeText(arr.toString(), Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun loadDiagnosticLogs(): List<DiagnosticLogEntry> = synchronized(fileLock) {
        if (!logsJsonFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(logsJsonFile.readText(Charsets.UTF_8))
            buildList(arr.length().coerceAtMost(MAX_PERSISTED_UI_LOGS)) {
                for (i in 0 until arr.length()) {
                    val o = arr.optJSONObject(i) ?: continue
                    val lvlRaw = o.optString("level", "info")
                    val level = LogLevel.entries.find { it.wireValue == lvlRaw } ?: LogLevel.INFO
                    add(
                        DiagnosticLogEntry(
                            id = o.optString("id").ifEmpty { UUID.randomUUID().toString() },
                            timestamp = o.optLong("timestamp", System.currentTimeMillis()),
                            level = level,
                            category = o.optString("category", "sync"),
                            message = o.optString("message", ""),
                            detail = o.optString("detail", "").takeIf { it.isNotEmpty() }
                        )
                    )
                }
            }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun saveDiagnosticLogs(list: List<DiagnosticLogEntry>) = synchronized(fileLock) {
        try {
            val capped = compactLogsPreservingErrors(list, MAX_PERSISTED_UI_LOGS)
            val arr = JSONArray()
            for (l in capped) {
                arr.put(JSONObject().apply {
                    put("id", l.id)
                    put("timestamp", l.timestamp)
                    put("level", l.level.wireValue)
                    put("category", l.category)
                    put("message", l.message)
                    if (!l.detail.isNullOrEmpty()) put("detail", l.detail)
                })
            }
            logsJsonFile.writeText(arr.toString(), Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun appendPersistentErrorLine(entry: DiagnosticLogEntry) = synchronized(fileLock) {
        try {
            rotateErrorLogIfNeededLocked()
            val fmt = SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
            val ts = fmt.format(Date(entry.timestamp))
            val detailSuffix = if (!entry.detail.isNullOrEmpty()) " | ${entry.detail}" else ""
            val line = "[$ts] [${entry.level.wireValue.uppercase(Locale.US)}] [${entry.category}] ${entry.message}$detailSuffix\n"
            errorLogTextFile.appendText(line, Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun writeCrashLogSync(threadName: String, throwable: Throwable, contextSummary: String) = synchronized(fileLock) {
        try {
            val now = System.currentTimeMillis()
            val trace = Log.getStackTraceString(throwable)
            val entry = DiagnosticLogEntry(
                id = UUID.randomUUID().toString(),
                timestamp = now,
                level = LogLevel.ERROR,
                category = "worker",
                message = "未処理例外によりアプリ停止 (${throwable.javaClass.simpleName}): ${throwable.message ?: "unknown"}",
                detail = "thread=$threadName ($contextSummary) ${trace.replace('\n', ' ').take(400)}"
            )
            val existing = loadDiagnosticLogs()
            saveDiagnosticLogs(listOf(entry) + existing)

            rotateErrorLogIfNeededLocked()
            val fmt = SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)
            val block = buildString {
                append("\n=== UNCAUGHT CRASH [").append(fmt.format(Date(now))).append("] ===\n")
                append("Thread: ").append(threadName).append('\n')
                append("Context: ").append(contextSummary).append('\n')
                append(trace)
                if (!trace.endsWith('\n')) append('\n')
                append("=== END CRASH ===\n")
            }
            errorLogTextFile.appendText(block, Charsets.UTF_8)
        } catch (_: Throwable) {
        }
    }

    fun readRollingErrorLogTail(maxBytes: Int = KEEP_ERROR_LOG_TAIL_BYTES): String = synchronized(fileLock) {
        if (!errorLogTextFile.exists()) return ""
        return try {
            val len = errorLogTextFile.length()
            if (len <= 0L) return ""
            if (len <= maxBytes.toLong()) {
                errorLogTextFile.readText(Charsets.UTF_8)
            } else {
                val all = errorLogTextFile.readBytes()
                val start = (all.size - maxBytes).coerceAtLeast(0)
                String(all, start, all.size - start, Charsets.UTF_8)
            }
        } catch (_: Throwable) {
            ""
        }
    }

    fun clearDiagnosticLogs() = synchronized(fileLock) {
        try {
            if (logsJsonFile.exists()) logsJsonFile.delete()
        } catch (_: Throwable) {
        }
        try {
            if (errorLogTextFile.exists()) errorLogTextFile.delete()
        } catch (_: Throwable) {
        }
    }

    private fun rotateErrorLogIfNeededLocked() {
        try {
            if (errorLogTextFile.exists() && errorLogTextFile.length() > MAX_ERROR_LOG_FILE_BYTES) {
                val bytes = errorLogTextFile.readBytes()
                val start = (bytes.size - KEEP_ERROR_LOG_TAIL_BYTES).coerceAtLeast(0)
                val tail = String(bytes, start, bytes.size - start, Charsets.UTF_8)
                val firstNewline = tail.indexOf('\n')
                val trimmed = if (firstNewline in 0 until 1024) tail.substring(firstNewline + 1) else tail
                errorLogTextFile.writeText(trimmed, Charsets.UTF_8)
            }
        } catch (_: Throwable) {
        }
    }

    private fun compactLogsPreservingErrors(
        list: List<DiagnosticLogEntry>,
        maxCount: Int
    ): List<DiagnosticLogEntry> {
        if (list.size <= maxCount) return list
        val recentQuota = (maxCount * 2) / 3
        val out = ArrayList<DiagnosticLogEntry>(maxCount)
        val seenIds = HashSet<String>(maxCount)
        for (i in 0 until recentQuota.coerceAtMost(list.size)) {
            val item = list[i]
            if (seenIds.add(item.id)) out.add(item)
        }
        for (i in recentQuota until list.size) {
            if (out.size >= maxCount) break
            val item = list[i]
            if ((item.level == LogLevel.ERROR || item.level == LogLevel.WARN) && seenIds.add(item.id)) {
                out.add(item)
            }
        }
        if (out.size < maxCount) {
            for (i in recentQuota until list.size) {
                if (out.size >= maxCount) break
                val item = list[i]
                if (seenIds.add(item.id)) out.add(item)
            }
        }
        return out
    }
}
