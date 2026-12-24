package com.syncbridge.nativeapp.sync

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import com.syncbridge.nativeapp.protocol.DeviceRole
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import kotlin.math.abs

data class HashCacheEntryInput(
    val relativePath: String,
    val size: Long,
    val lastModified: Long,
    val sha256: String
)

data class ReconcileScanResult(
    val files: List<FileEntryMeta>,
    val hitCount: Int,
    val prunedCount: Int
)

/**
 * Persistent SQLite hash cache stored in `syncbridge.db`.
 * Stores (role, root_folder, folder_path, file_name, relative_path, file_size, last_modified, sha256)
 * for both sender and receiver folders, and removes stale entries when files no longer exist.
 */
class SyncHashCacheDb(context: Context) : SQLiteOpenHelper(
    context.applicationContext,
    DB_NAME,
    null,
    DB_VERSION
) {
    companion object {
        const val DB_NAME = "syncbridge.db"
        private const val DB_VERSION = 1
        private const val TABLE_NAME = "file_hash_cache"
        private const val MTIME_TOLERANCE_MS = 2000L
    }

    private val dbLock = Any()

    private data class CachedRow(
        val relativePath: String,
        val folderPath: String,
        val fileName: String,
        val fileSize: Long,
        val lastModified: Long,
        val sha256: String
    )

    init {
        setWriteAheadLoggingEnabled(true)
    }

    override fun onCreate(db: SQLiteDatabase) {
        ensureSchema(db)
    }

    override fun onUpgrade(db: SQLiteDatabase, oldVersion: Int, newVersion: Int) {
        ensureSchema(db)
    }

    private fun ensureSchema(db: SQLiteDatabase) {
        db.execSQL(
            """
            CREATE TABLE IF NOT EXISTS $TABLE_NAME (
              role TEXT NOT NULL,
              root_folder TEXT NOT NULL,
              folder_path TEXT NOT NULL,
              file_name TEXT NOT NULL,
              relative_path TEXT NOT NULL,
              file_size INTEGER NOT NULL,
              last_modified INTEGER NOT NULL DEFAULT 0,
              sha256 TEXT NOT NULL,
              updated_at INTEGER NOT NULL,
              PRIMARY KEY (role, root_folder, relative_path)
            )
            """.trimIndent()
        )
        db.execSQL(
            """
            CREATE INDEX IF NOT EXISTS idx_hash_cache_lookup
              ON $TABLE_NAME (role, root_folder, folder_path, file_name, file_size)
            """.trimIndent()
        )
    }

    private fun splitFolderAndFileName(rootFolderName: String, relativePath: String): Pair<String, String> {
        val cleanRel = relativePath.trimStart('/')
        val slashIdx = cleanRel.lastIndexOf('/')
        val fileName = if (slashIdx >= 0) cleanRel.substring(slashIdx + 1) else cleanRel
        val subDir = if (slashIdx > 0) cleanRel.substring(0, slashIdx) else ""
        val baseRoot = rootFolderName.trim().ifEmpty { "root" }
        val folderPath = if (subDir.isNotEmpty()) "$baseRoot/$subDir" else baseRoot
        return folderPath to fileName
    }

    private fun isHiddenPath(relativePath: String): Boolean {
        if (relativePath.isEmpty()) return false
        var start = 0
        val len = relativePath.length
        while (start < len) {
            val slash = relativePath.indexOf('/', start)
            val end = if (slash < 0) len else slash
            if (end > start && relativePath[start] == '.') {
                return true
            }
            start = end + 1
        }
        return false
    }

    private fun mtimeCompatible(cachedMtime: Long, fileMtime: Long): Boolean {
        if (cachedMtime <= 0L || fileMtime <= 0L) return true
        return abs(cachedMtime - fileMtime) <= MTIME_TOLERANCE_MS
    }

    fun reconcileScannedFiles(
        role: DeviceRole,
        rootFolder: String,
        rootFolderName: String,
        scannedFiles: List<FileEntryMeta>,
        skipHiddenFiles: Boolean
    ): ReconcileScanResult {
        if (rootFolder.isEmpty()) {
            return ReconcileScanResult(scannedFiles, hitCount = 0, prunedCount = 0)
        }
        synchronized(dbLock) {
            val db = writableDatabase
            val roleWire = role.wireValue
            val cachedByPath = HashMap<String, CachedRow>(scannedFiles.size.coerceAtLeast(16))

            db.rawQuery(
                "SELECT relative_path, folder_path, file_name, file_size, last_modified, sha256 FROM $TABLE_NAME WHERE role = ? AND root_folder = ?",
                arrayOf(roleWire, rootFolder)
            ).use { cursor ->
                val idxRel = cursor.getColumnIndexOrThrow("relative_path")
                val idxFolder = cursor.getColumnIndexOrThrow("folder_path")
                val idxName = cursor.getColumnIndexOrThrow("file_name")
                val idxSize = cursor.getColumnIndexOrThrow("file_size")
                val idxMtime = cursor.getColumnIndexOrThrow("last_modified")
                val idxSha = cursor.getColumnIndexOrThrow("sha256")
                while (cursor.moveToNext()) {
                    val rel = cursor.getString(idxRel) ?: ""
                    if (rel.isEmpty()) continue
                    cachedByPath[rel] = CachedRow(
                        relativePath = rel,
                        folderPath = cursor.getString(idxFolder) ?: "",
                        fileName = cursor.getString(idxName) ?: "",
                        fileSize = cursor.getLong(idxSize),
                        lastModified = cursor.getLong(idxMtime),
                        sha256 = cursor.getString(idxSha) ?: ""
                    )
                }
            }

            val scannedPathSet = HashSet<String>(scannedFiles.size * 2 + 1)
            val hydrated = ArrayList<FileEntryMeta>(scannedFiles.size)
            val toUpsert = ArrayList<Pair<FileEntryMeta, Pair<String, String>>>()
            var hitCount = 0

            for (file in scannedFiles) {
                scannedPathSet.add(file.relativePath)
                val (folderPath, fileName) = splitFolderAndFileName(rootFolderName, file.relativePath)
                val cached = cachedByPath[file.relativePath]
                if (file.hash.isNullOrEmpty() &&
                    cached != null &&
                    cached.sha256.isNotEmpty() &&
                    cached.fileName == fileName &&
                    cached.folderPath == folderPath &&
                    cached.fileSize == file.size &&
                    mtimeCompatible(cached.lastModified, file.lastModified)
                ) {
                    hydrated.add(file.copy(hash = cached.sha256))
                    hitCount++
                } else {
                    hydrated.add(file)
                    if (!file.hash.isNullOrEmpty()) {
                        val sameAsCache = cached != null &&
                            cached.sha256 == file.hash &&
                            cached.fileName == fileName &&
                            cached.folderPath == folderPath &&
                            cached.fileSize == file.size &&
                            mtimeCompatible(cached.lastModified, file.lastModified)
                        if (!sameAsCache) {
                            toUpsert.add(file to (folderPath to fileName))
                        }
                    }
                }
            }

            val toDelete = ArrayList<String>()
            for (rel in cachedByPath.keys) {
                if (!scannedPathSet.contains(rel)) {
                    if (skipHiddenFiles && isHiddenPath(rel)) continue
                    toDelete.add(rel)
                }
            }

            if (toDelete.isNotEmpty() || toUpsert.isNotEmpty()) {
                val now = System.currentTimeMillis()
                db.beginTransaction()
                try {
                    if (toDelete.isNotEmpty()) {
                        val delStmt = db.compileStatement(
                            "DELETE FROM $TABLE_NAME WHERE role = ? AND root_folder = ? AND relative_path = ?"
                        )
                        try {
                            for (rel in toDelete) {
                                delStmt.clearBindings()
                                delStmt.bindString(1, roleWire)
                                delStmt.bindString(2, rootFolder)
                                delStmt.bindString(3, rel)
                                delStmt.executeUpdateDelete()
                            }
                        } finally {
                            delStmt.close()
                        }
                    }
                    if (toUpsert.isNotEmpty()) {
                        val upsertStmt = db.compileStatement(
                            """
                            INSERT OR REPLACE INTO $TABLE_NAME
                            (role, root_folder, folder_path, file_name, relative_path, file_size, last_modified, sha256, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                            """.trimIndent()
                        )
                        try {
                            for ((file, folderAndName) in toUpsert) {
                                val (folderPath, fileName) = folderAndName
                                upsertStmt.clearBindings()
                                upsertStmt.bindString(1, roleWire)
                                upsertStmt.bindString(2, rootFolder)
                                upsertStmt.bindString(3, folderPath)
                                upsertStmt.bindString(4, fileName)
                                upsertStmt.bindString(5, file.relativePath)
                                upsertStmt.bindLong(6, file.size)
                                upsertStmt.bindLong(7, file.lastModified)
                                upsertStmt.bindString(8, file.hash ?: "")
                                upsertStmt.bindLong(9, now)
                                upsertStmt.executeInsert()
                            }
                        } finally {
                            upsertStmt.close()
                        }
                    }
                    db.setTransactionSuccessful()
                } finally {
                    db.endTransaction()
                }
            }

            return ReconcileScanResult(
                files = hydrated,
                hitCount = hitCount,
                prunedCount = toDelete.size
            )
        }
    }

    fun upsertEntries(
        role: DeviceRole,
        rootFolder: String,
        rootFolderName: String,
        entries: List<HashCacheEntryInput>
    ) {
        if (rootFolder.isEmpty() || entries.isEmpty()) return
        val valid = entries.filter { it.relativePath.isNotEmpty() && it.sha256.isNotEmpty() }
        if (valid.isEmpty()) return

        synchronized(dbLock) {
            val db = writableDatabase
            val roleWire = role.wireValue
            val now = System.currentTimeMillis()
            db.beginTransaction()
            try {
                val stmt = db.compileStatement(
                    """
                    INSERT OR REPLACE INTO $TABLE_NAME
                    (role, root_folder, folder_path, file_name, relative_path, file_size, last_modified, sha256, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """.trimIndent()
                )
                try {
                    for (entry in valid) {
                        val (folderPath, fileName) = splitFolderAndFileName(rootFolderName, entry.relativePath)
                        stmt.clearBindings()
                        stmt.bindString(1, roleWire)
                        stmt.bindString(2, rootFolder)
                        stmt.bindString(3, folderPath)
                        stmt.bindString(4, fileName)
                        stmt.bindString(5, entry.relativePath)
                        stmt.bindLong(6, entry.size)
                        stmt.bindLong(7, entry.lastModified)
                        stmt.bindString(8, entry.sha256)
                        stmt.bindLong(9, now)
                        stmt.executeInsert()
                    }
                } finally {
                    stmt.close()
                }
                db.setTransactionSuccessful()
            } finally {
                db.endTransaction()
            }
        }
    }

    fun deleteEntries(
        role: DeviceRole,
        rootFolder: String,
        relativePaths: List<String>
    ): Int {
        if (rootFolder.isEmpty() || relativePaths.isEmpty()) return 0
        val clean = relativePaths.filter { it.isNotEmpty() }
        if (clean.isEmpty()) return 0

        synchronized(dbLock) {
            val db = writableDatabase
            val roleWire = role.wireValue
            var deleted = 0
            db.beginTransaction()
            try {
                val stmt = db.compileStatement(
                    "DELETE FROM $TABLE_NAME WHERE role = ? AND root_folder = ? AND relative_path = ?"
                )
                try {
                    for (rel in clean) {
                        stmt.clearBindings()
                        stmt.bindString(1, roleWire)
                        stmt.bindString(2, rootFolder)
                        stmt.bindString(3, rel)
                        deleted += stmt.executeUpdateDelete()
                    }
                } finally {
                    stmt.close()
                }
                db.setTransactionSuccessful()
            } finally {
                db.endTransaction()
            }
            return deleted
        }
    }
}
