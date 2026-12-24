package com.syncbridge.nativeapp.sync

import com.syncbridge.nativeapp.protocol.DiffItem
import com.syncbridge.nativeapp.protocol.DiffStatus
import com.syncbridge.nativeapp.protocol.DiffSummary
import com.syncbridge.nativeapp.protocol.FileEntryMeta
import com.syncbridge.nativeapp.protocol.FolderSummaryNode
import com.syncbridge.nativeapp.protocol.ManifestEntry
import com.syncbridge.nativeapp.protocol.SyncOptions
import com.syncbridge.nativeapp.protocol.SyncScope
import kotlin.math.abs

data class DiffComputationResult(
    val summary: DiffSummary,
    val ambiguousPaths: List<String>
)

/**
 * Pure in-memory differential planner and folder-tree builder.
 * Never touches storage I/O during UI tree construction.
 */
object DiffAndTreeEngine {
    private const val MTIME_TOLERANCE_MS = 2000L

    fun normalizeSelectedFolders(folders: List<String>): List<String> {
        val clean = folders.map { it.trim('/') }.filter { it.isNotEmpty() }.distinct().sorted()
        val kept = ArrayList<String>(clean.size)
        for (f in clean) {
            if (kept.none { parent -> f == parent || f.startsWith("$parent/") }) {
                kept.add(f)
            }
        }
        return kept
    }

    fun isHiddenRelativePath(relativePath: String): Boolean {
        val parts = relativePath.split('/')
        return parts.any { it.startsWith('.') && it.isNotEmpty() }
    }

    fun filterByScope(files: List<FileEntryMeta>, scope: SyncScope?): List<FileEntryMeta> {
        if (scope == null || scope.selectedFolderPaths.isEmpty()) return files
        val normalized = normalizeSelectedFolders(scope.selectedFolderPaths)
        return files.filter { f ->
            normalized.any { folder ->
                f.relativePath == folder || f.relativePath.startsWith("$folder/")
            }
        }
    }

    fun computeDifferentialPlanWithAmbiguous(
        sourceFiles: List<FileEntryMeta>,
        destFiles: List<FileEntryMeta>,
        destManifest: Map<String, ManifestEntry>,
        options: SyncOptions,
        scope: SyncScope? = null
    ): DiffComputationResult {
        val scopedSource = filterByScope(sourceFiles, scope).filter {
            !options.skipHiddenFiles || !isHiddenRelativePath(it.relativePath)
        }
        val destByPath = HashMap<String, FileEntryMeta>(destFiles.size)
        for (d in destFiles) {
            destByPath[d.relativePath] = d
        }

        val items = ArrayList<DiffItem>(scopedSource.size)
        val ambiguousPaths = ArrayList<String>()
        var totalSourceBytes = 0L
        var newCount = 0
        var updatedCount = 0
        var unchangedCount = 0
        var deletedCount = 0
        var transferFileCount = 0
        var bytesToTransfer = 0L
        var bytesSaved = 0L

        val sourcePathsSeen = HashSet<String>(scopedSource.size)
        for (src in scopedSource) {
            sourcePathsSeen.add(src.relativePath)
            totalSourceBytes += src.size
            val dst = destByPath[src.relativePath]
            val man = destManifest[src.relativePath]

            if (dst == null) {
                newCount++
                transferFileCount++
                bytesToTransfer += src.size
                items.add(
                    DiffItem(
                        relativePath = src.relativePath,
                        destRelativePath = src.relativePath,
                        status = DiffStatus.NEW,
                        sourceSize = src.size,
                        sourceLastModified = src.lastModified,
                        sourceHash = src.hash,
                        reason = "受信先に存在しない新規ファイル"
                    )
                )
                continue
            }

            val sizeMatches = dst.size == src.size
            val manifestHash = if (
                man != null &&
                man.destSize == dst.size &&
                abs(man.destLastModifiedAtBackup - dst.lastModified) <= MTIME_TOLERANCE_MS &&
                !man.sourceHash.isNullOrEmpty()
            ) man.sourceHash else null
            val destKnownHash = dst.hash?.takeIf { it.isNotEmpty() } ?: manifestHash
            val hashMatches = !src.hash.isNullOrEmpty() && !destKnownHash.isNullOrEmpty() && src.hash == destKnownHash

            if (sizeMatches && hashMatches) {
                unchangedCount++
                bytesSaved += src.size
                items.add(
                    DiffItem(
                        relativePath = src.relativePath,
                        destRelativePath = src.relativePath,
                        status = DiffStatus.UNCHANGED,
                        sourceSize = src.size,
                        sourceLastModified = src.lastModified,
                        destSize = dst.size,
                        sourceHash = src.hash,
                        reason = "ファイル名・サイズ・SHA-256 ハッシュが一致（スキップ）"
                    )
                )
            } else {
                if (options.verifyHashOnMtimeMismatch && sizeMatches && (src.hash.isNullOrEmpty() || destKnownHash.isNullOrEmpty())) {
                    ambiguousPaths.add(src.relativePath)
                }
                updatedCount++
                transferFileCount++
                bytesToTransfer += src.size
                items.add(
                    DiffItem(
                        relativePath = src.relativePath,
                        destRelativePath = src.relativePath,
                        status = DiffStatus.UPDATED,
                        sourceSize = src.size,
                        sourceLastModified = src.lastModified,
                        destSize = dst.size,
                        sourceHash = src.hash,
                        reason = when {
                            !sizeMatches -> "サイズ不一致 (${dst.size} → ${src.size})"
                            src.hash.isNullOrEmpty() || destKnownHash.isNullOrEmpty() -> "ハッシュ照合対象（未一致のためコピー対象）"
                            else -> "SHA-256 ハッシュ不一致のため再コピー"
                        }
                    )
                )
            }
        }

        if (options.deleteRemoved && (scope == null || scope.selectedFolderPaths.isEmpty())) {
            for (dst in destFiles) {
                if (options.skipHiddenFiles && isHiddenRelativePath(dst.relativePath)) continue
                if (!sourcePathsSeen.contains(dst.relativePath)) {
                    deletedCount++
                    items.add(
                        DiffItem(
                            relativePath = dst.relativePath,
                            destRelativePath = dst.relativePath,
                            status = DiffStatus.DELETED,
                            sourceSize = 0L,
                            sourceLastModified = 0L,
                            destSize = dst.size,
                            reason = "送信元から削除済み"
                        )
                    )
                }
            }
        }

        val summary = DiffSummary(
            totalSourceFiles = scopedSource.size,
            candidateFiles = scopedSource.size,
            totalSourceBytes = totalSourceBytes,
            newCount = newCount,
            updatedCount = updatedCount,
            unchangedCount = unchangedCount,
            deletedCount = deletedCount,
            transferFileCount = transferFileCount,
            bytesToTransfer = bytesToTransfer,
            bytesSaved = bytesSaved,
            items = items
        )
        return DiffComputationResult(summary, ambiguousPaths)
    }

    fun computeDifferentialPlan(
        sourceFiles: List<FileEntryMeta>,
        destFiles: List<FileEntryMeta>,
        destManifest: Map<String, ManifestEntry>,
        options: SyncOptions,
        scope: SyncScope? = null
    ): DiffSummary = computeDifferentialPlanWithAmbiguous(sourceFiles, destFiles, destManifest, options, scope).summary

    /**
     * Aggregates files into top-2-level folder summary nodes purely in memory
     * so UI updates remain fast even with 50,000+ files.
     */
    fun buildFolderSummaries(files: List<FileEntryMeta>, maxNodes: Int = 250): List<FolderSummaryNode> {
        if (files.isEmpty()) return emptyList()
        val counts = LinkedHashMap<String, Pair<Int, Long>>()
        var rootFiles = 0
        var rootBytes = 0L

        for (f in files) {
            rootFiles++
            rootBytes += f.size
            val parts = f.relativePath.split('/').filter { it.isNotEmpty() }
            if (parts.size <= 1) continue
            var acc = ""
            val maxDepth = (parts.size - 1).coerceAtMost(2)
            for (i in 0 until maxDepth) {
                acc = if (acc.isEmpty()) parts[i] else "$acc/${parts[i]}"
                val prev = counts[acc]
                counts[acc] = if (prev == null) (1 to f.size) else ((prev.first + 1) to (prev.second + f.size))
            }
        }

        val list = ArrayList<FolderSummaryNode>(counts.size + 1)
        list.add(FolderSummaryNode(name = "ルート全体", path = "", fileCount = rootFiles, totalBytes = rootBytes, depth = 0))
        counts.entries
            .sortedBy { it.key }
            .take(maxNodes)
            .forEach { (path, stats) ->
                val depth = path.count { it == '/' } + 1
                val name = path.substringAfterLast('/')
                list.add(
                    FolderSummaryNode(
                        name = name,
                        path = path,
                        fileCount = stats.first,
                        totalBytes = stats.second,
                        depth = depth
                    )
                )
            }
        return list
    }
}
