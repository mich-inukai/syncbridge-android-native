package com.syncbridge.nativeapp.pipeline

import android.content.Context
import android.os.Build
import android.os.Environment
import android.os.StatFs
import android.os.storage.StorageManager
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.util.Locale

data class StorageRootInfo(
    val id: String,
    val label: String,
    val path: String,
    val isSdCard: Boolean,
    val availableBytes: Long,
    val totalBytes: Long
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("id", id)
        put("label", label)
        put("path", path)
        put("isSdCard", isSdCard)
        put("availableBytes", availableBytes)
        put("totalBytes", totalBytes)
    }
}

data class FolderTreeNodeInfo(
    val name: String,
    val relativePath: String,
    val hasChildren: Boolean
) {
    fun toJson(): JSONObject = JSONObject().apply {
        put("name", name)
        put("relativePath", relativePath)
        put("hasChildren", hasChildren)
    }
}

/**
 * Enumerates mounted internal storage and external SD card roots and lazily lists
 * subdirectories for the 2-pane visual rule creator.
 */
object StorageVolumeBrowser {
    private val IGNORED_DIR_NAMES = setOf(
        ".trash",
        ".thumbnails",
        "lost.dir",
        "system volume information"
    )

    @Suppress("DEPRECATION")
    fun listMountedRoots(context: Context): List<StorageRootInfo> {
        val roots = LinkedHashMap<String, StorageRootInfo>()

        fun addCandidate(id: String, dir: File?, labelHint: String?, isSdCard: Boolean) {
            if (dir == null) return
            val canonical = try {
                dir.canonicalFile
            } catch (_: Throwable) {
                dir
            }
            if (!canonical.exists() || !canonical.isDirectory) return
            val key = id.trim().ifEmpty { if (isSdCard) canonical.name else "primary" }
            if (roots.containsKey(key)) return

            var avail = 0L
            var total = 0L
            try {
                val stat = StatFs(canonical.absolutePath)
                avail = stat.availableBytes
                total = stat.totalBytes
            } catch (_: Throwable) {
            }

            val label = when {
                !isSdCard -> "内部ストレージ"
                !labelHint.isNullOrBlank() && !labelHint.equals(key, ignoreCase = true) ->
                    "SDカード ($labelHint)"
                else -> "SDカード ($key)"
            }

            roots[key] = StorageRootInfo(
                id = key,
                label = label,
                path = canonical.absolutePath,
                isSdCard = isSdCard,
                availableBytes = avail,
                totalBytes = total
            )
        }

        // 1. Primary internal storage
        val primaryDir = try {
            Environment.getExternalStorageDirectory()
        } catch (_: Throwable) {
            File("/storage/emulated/0")
        }
        addCandidate("primary", primaryDir, "内部ストレージ", isSdCard = false)

        // 2. StorageManager storageVolumes (API 30+ exposes volume.directory directly)
        try {
            val sm = context.getSystemService(Context.STORAGE_SERVICE) as? StorageManager
            if (sm != null && Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                for (vol in sm.storageVolumes) {
                    if (vol.state != Environment.MEDIA_MOUNTED &&
                        vol.state != Environment.MEDIA_MOUNTED_READ_ONLY
                    ) {
                        continue
                    }
                    val isPrimary = vol.isPrimary
                    val uuid = vol.uuid?.trim()
                    val dir: File? = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
                        vol.directory
                    } else if (isPrimary) {
                        primaryDir
                    } else if (!uuid.isNullOrEmpty()) {
                        File("/storage", uuid)
                    } else {
                        null
                    }
                    val desc = try {
                        vol.getDescription(context)
                    } catch (_: Throwable) {
                        null
                    }
                    if (isPrimary) {
                        addCandidate("primary", dir ?: primaryDir, desc, isSdCard = false)
                    } else if (vol.isRemovable || (!uuid.isNullOrEmpty() && dir != null)) {
                        val rootId = uuid?.takeIf { it.isNotEmpty() } ?: dir?.name ?: continue
                        addCandidate(rootId, dir, desc, isSdCard = true)
                    }
                }
            }
        } catch (_: Throwable) {
        }

        // 3. Fallback: derive mount root from Context.getExternalFilesDirs(null)
        try {
            val extDirs = context.getExternalFilesDirs(null)
            for (d in extDirs) {
                if (d == null) continue
                val abs = d.absolutePath
                val androidIdx = abs.indexOf("/Android/data/")
                if (androidIdx <= 0) continue
                val mountPath = abs.substring(0, androidIdx)
                val mountFile = File(mountPath)
                if (!mountFile.exists() || !mountFile.isDirectory) continue
                val isPrimaryPath = mountPath == primaryDir.absolutePath ||
                    mountPath == "/storage/emulated/0"
                val id = if (isPrimaryPath) "primary" else mountFile.name
                addCandidate(id, mountFile, null, isSdCard = !isPrimaryPath)
            }
        } catch (_: Throwable) {
        }

        // 4. Fallback: scan /storage for mounted removable volumes (e.g. /storage/XXXX-XXXX)
        try {
            val storageDir = File("/storage")
            val children = storageDir.listFiles()
            if (children != null) {
                for (child in children) {
                    val name = child.name
                    if (name.equals("emulated", ignoreCase = true) ||
                        name.equals("self", ignoreCase = true) ||
                        name.startsWith(".")
                    ) {
                        continue
                    }
                    if (child.isDirectory && child.canRead()) {
                        addCandidate(name, child, null, isSdCard = true)
                    }
                }
            }
        } catch (_: Throwable) {
        }

        return roots.values.toList()
    }

    fun resolveRootDirectory(context: Context, rootId: String): File? {
        val cleanId = rootId.trim()
        if (cleanId.isEmpty()) return null
        val mounted = listMountedRoots(context)
        val matched = mounted.firstOrNull { it.id.equals(cleanId, ignoreCase = true) }
        if (matched != null) {
            return File(matched.path)
        }
        return if (cleanId.equals("primary", ignoreCase = true)) {
            @Suppress("DEPRECATION")
            Environment.getExternalStorageDirectory()
        } else if (!cleanId.contains('/') && !cleanId.contains('\\') && cleanId != ".." && cleanId != ".") {
            val f = File("/storage", cleanId)
            if (f.exists() && f.isDirectory) f else null
        } else {
            null
        }
    }

    fun sanitizeRelativePath(raw: String): String {
        val parts = raw.replace('\\', '/')
            .split('/')
            .map { it.trim() }
            .filter { it.isNotEmpty() && it != "." && it != ".." && !it.contains('\u0000') }
        return parts.joinToString("/")
    }

    fun listChildFolders(
        context: Context,
        rootId: String,
        relativePath: String
    ): List<FolderTreeNodeInfo> {
        val rootDir = resolveRootDirectory(context, rootId)
            ?: throw IllegalArgumentException("ストレージが見つかりません: $rootId")
        val cleanRel = sanitizeRelativePath(relativePath)
        val targetDir = if (cleanRel.isEmpty()) rootDir else File(rootDir, cleanRel)

        val canonicalRoot = rootDir.canonicalPath
        val canonicalTarget = targetDir.canonicalPath
        if (canonicalTarget != canonicalRoot &&
            !canonicalTarget.startsWith("$canonicalRoot${File.separator}")
        ) {
            throw SecurityException("許可されていないパスです")
        }
        if (!targetDir.exists() || !targetDir.isDirectory) {
            return emptyList()
        }

        val entries = targetDir.listFiles() ?: return emptyList()
        val out = ArrayList<FolderTreeNodeInfo>()
        for (child in entries) {
            if (!child.isDirectory) continue
            val name = child.name
            if (name.isEmpty() || name.startsWith(".")) continue
            if (IGNORED_DIR_NAMES.contains(name.lowercase(Locale.ROOT))) continue

            val childRel = if (cleanRel.isEmpty()) name else "$cleanRel/$name"
            val hasSub = try {
                val sub = child.listFiles()
                sub != null && sub.any { s ->
                    s.isDirectory && !s.name.startsWith(".") &&
                        !IGNORED_DIR_NAMES.contains(s.name.lowercase(Locale.ROOT))
                }
            } catch (_: Throwable) {
                false
            }
            out.add(FolderTreeNodeInfo(name = name, relativePath = childRel, hasChildren = hasSub))
        }

        out.sortWith(compareBy(String.CASE_INSENSITIVE_ORDER) { it.name })
        return out
    }

    fun createFolder(
        context: Context,
        rootId: String,
        parentRelPath: String,
        folderName: String
    ): String {
        val rootDir = resolveRootDirectory(context, rootId)
            ?: throw IllegalArgumentException("ストレージが見つかりません: $rootId")
        val safeName = folderName.trim()
            .replace(Regex("[\\\\/:*?\"<>|]"), "_")
            .trim('.')
            .take(120)
        if (safeName.isEmpty()) {
            throw IllegalArgumentException("有効なフォルダ名を入力してください")
        }
        val cleanParent = sanitizeRelativePath(parentRelPath)
        val parentDir = if (cleanParent.isEmpty()) rootDir else File(rootDir, cleanParent)
        val newDir = File(parentDir, safeName)

        val canonicalRoot = rootDir.canonicalPath
        val canonicalNew = newDir.canonicalPath
        if (!canonicalNew.startsWith("$canonicalRoot${File.separator}")) {
            throw SecurityException("許可されていないフォルダパスです")
        }
        if (!newDir.exists() && !newDir.mkdirs()) {
            throw IllegalStateException("フォルダを作成できませんでした（権限またはSDカード書込制限を確認してください）")
        }
        return if (cleanParent.isEmpty()) safeName else "$cleanParent/$safeName"
    }

    fun rootsToJsonString(context: Context): String {
        val hasAll = StorageSafEngine.hasAllFilesAccess(context)
        val list = listMountedRoots(context)
        return JSONObject().apply {
            put("ok", true)
            put("hasAllFilesAccess", hasAll)
            put("roots", JSONArray().apply {
                for (r in list) put(r.toJson())
            })
        }.toString()
    }
}
