package com.syncbridge.nativeapp.sync

import android.content.Context
import android.os.Build
import com.syncbridge.nativeapp.protocol.CoupledDeviceEntry
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.SavedFolderProfile
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncRecord
import org.json.JSONArray
import org.json.JSONObject
import java.io.File

/**
 * Local device persistence for settings, SAF folder profiles, coupled auto-connect pairs,
 * and backup history using SharedPreferences + app-private JSON files.
 */
class LocalPersistence(private val context: Context) {
    private val prefs = context.getSharedPreferences("syncbridge_native_prefs", Context.MODE_PRIVATE)
    private val profilesFile = File(context.filesDir, "saved_profiles.json")
    private val historyFile = File(context.filesDir, "sync_history.json")
    private val coupledFile = File(context.filesDir, "coupled_devices.json")

    fun getServerUrl(): String =
        prefs.getString(
            "server_url",
            "https://ais-pre-3k5bikc53wxhynbgsttnw3-383801105912.asia-east1.run.app"
        ) ?: "https://ais-pre-3k5bikc53wxhynbgsttnw3-383801105912.asia-east1.run.app"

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
        val created = java.util.UUID.randomUUID().toString()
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

    fun getSyncOptions(): SyncOptions = SyncOptions(
        deleteRemoved = prefs.getBoolean("opt_delete_removed", false),
        verifyHashOnMtimeMismatch = prefs.getBoolean("opt_verify_hash", true),
        skipHiddenFiles = prefs.getBoolean("opt_skip_hidden", true)
    )

    fun saveSyncOptions(options: SyncOptions) {
        prefs.edit()
            .putBoolean("opt_delete_removed", options.deleteRemoved)
            .putBoolean("opt_verify_hash", options.verifyHashOnMtimeMismatch)
            .putBoolean("opt_skip_hidden", options.skipHiddenFiles)
            .apply()
    }

    fun loadProfiles(): List<SavedFolderProfile> {
        if (!profilesFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(profilesFile.readText(Charsets.UTF_8))
            buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    add(
                        SavedFolderProfile(
                            id = o.optString("id"),
                            role = DeviceRole.fromWire(o.optString("role")),
                            folderName = o.optString("folderName"),
                            treeUriString = o.optString("treeUriString"),
                            lastSyncAt = o.optLong("lastSyncAt", 0L),
                            lastFileCount = o.optInt("lastFileCount", 0),
                            lastTotalBytes = o.optLong("lastTotalBytes", 0L)
                        )
                    )
                }
            }
        } catch (_: Throwable) {
            emptyList()
        }
    }

    fun saveProfiles(list: List<SavedFolderProfile>) {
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
            })
        }
        profilesFile.writeText(arr.toString(), Charsets.UTF_8)
    }

    fun loadCoupledDevices(): List<CoupledDeviceEntry> {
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

    fun saveCoupledDevices(list: List<CoupledDeviceEntry>) {
        val arr = JSONArray()
        for (c in list) {
            arr.put(JSONObject().apply {
                put("selfDeviceName", c.selfDeviceName)
                put("partnerDeviceName", c.partnerDeviceName)
                put("coupledAt", c.coupledAt)
            })
        }
        coupledFile.writeText(arr.toString(), Charsets.UTF_8)
    }

    fun loadHistory(): List<SyncRecord> {
        if (!historyFile.exists()) return emptyList()
        return try {
            val arr = JSONArray(historyFile.readText(Charsets.UTF_8))
            buildList(arr.length()) {
                for (i in 0 until arr.length()) {
                    val o = arr.getJSONObject(i)
                    add(
                        SyncRecord(
                            id = o.optString("id"),
                            role = DeviceRole.fromWire(o.optString("role")),
                            folderName = o.optString("folderName"),
                            peerName = o.optString("peerName"),
                            startedAt = o.optLong("startedAt", 0L),
                            completedAt = o.optLong("completedAt", 0L),
                            totalFilesScanned = o.optInt("totalFilesScanned", 0),
                            copiedFiles = o.optInt("copiedFiles", 0),
                            skippedFiles = o.optInt("skippedFiles", 0),
                            deletedFiles = o.optInt("deletedFiles", 0),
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

    fun saveHistory(list: List<SyncRecord>) {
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
                put("copiedFiles", r.copiedFiles)
                put("skippedFiles", r.skippedFiles)
                put("deletedFiles", r.deletedFiles)
                put("bytesTransferred", r.bytesTransferred)
                put("bytesSaved", r.bytesSaved)
                put("status", r.status)
                if (!r.errorMessage.isNullOrEmpty()) put("errorMessage", r.errorMessage)
            })
        }
        historyFile.writeText(arr.toString(), Charsets.UTF_8)
    }
}
