package com.syncbridge.nativeapp.pipeline

import android.media.ExifInterface
import android.media.MediaMetadataRetriever
import android.os.ParcelFileDescriptor
import java.io.ByteArrayInputStream
import java.io.File
import java.io.FileInputStream
import java.io.RandomAccessFile
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone

/**
 * Extracts original capture timestamps from image EXIF metadata and video container metadata,
 * and resolves the desired destination file timestamp according to user priority:
 *   1. Media capture timestamp (EXIF DateTimeOriginal / Video creation date) if available
 *   2. Original source file lastModified timestamp
 */
object MediaTimestampExtractor {
    private const val MIN_VALID_EPOCH_MS = 631_152_000_000L // 1990-01-01T00:00:00Z
    private const val MAC_TO_UNIX_EPOCH_OFFSET_SEC = 2_082_844_800L // 1904 -> 1970

    private val IMAGE_EXTENSIONS = setOf(
        "jpg", "jpeg", "heic", "heif", "webp", "png",
        "dng", "cr2", "nef", "arw", "orf", "rw2", "tif", "tiff"
    )

    private val VIDEO_EXTENSIONS = setOf(
        "mp4", "mov", "m4v", "3gp", "3gpp", "3g2",
        "mkv", "webm", "avi", "mts", "m2ts"
    )

    private val ISO_BMFF_EXTENSIONS = setOf("mp4", "mov", "m4v", "3gp", "3gpp", "3g2")

    private fun extensionOf(relativePath: String): String {
        val name = relativePath.substringAfterLast('/')
        val dot = name.lastIndexOf('.')
        if (dot < 0 || dot == name.length - 1) return ""
        return name.substring(dot + 1).lowercase(Locale.US)
    }

    fun isImageFile(relativePath: String): Boolean = IMAGE_EXTENSIONS.contains(extensionOf(relativePath))

    fun isVideoFile(relativePath: String): Boolean = VIDEO_EXTENSIONS.contains(extensionOf(relativePath))

    fun isMediaFile(relativePath: String): Boolean {
        val ext = extensionOf(relativePath)
        return IMAGE_EXTENSIONS.contains(ext) || VIDEO_EXTENSIONS.contains(ext)
    }

    fun isReasonableTimestamp(ms: Long): Boolean {
        if (ms < MIN_VALID_EPOCH_MS) return false
        val maxAllowed = System.currentTimeMillis() + 366L * 24L * 3600L * 1000L
        return ms <= maxAllowed
    }

    /**
     * Resolves the timestamp to apply to the copied destination file.
     * Returns 0L when timestamp preservation is disabled and no override applies.
     */
    fun resolveTargetTimestampMs(
        sourceLastModifiedMs: Long,
        captureTimestampMs: Long?,
        preserveTimestamp: Boolean,
        preferCaptureTimestamp: Boolean
    ): Long {
        if (preferCaptureTimestamp && captureTimestampMs != null && isReasonableTimestamp(captureTimestampMs)) {
            return captureTimestampMs
        }
        if (preserveTimestamp && isReasonableTimestamp(sourceLastModifiedMs)) {
            return sourceLastModifiedMs
        }
        return 0L
    }

    fun extractFromFile(relativePath: String, file: File): Long? {
        if (!file.exists() || !file.isFile || file.length() <= 16L) return null
        val ext = extensionOf(relativePath)
        if (IMAGE_EXTENSIONS.contains(ext)) {
            return extractImageExifFromFile(file)
        }
        if (VIDEO_EXTENSIONS.contains(ext)) {
            return extractVideoCaptureFromFile(file, ext)
        }
        return null
    }

    fun extractImageFromBytes(relativePath: String, bytes: ByteArray): Long? {
        if (!isImageFile(relativePath) || bytes.size <= 16) return null
        return try {
            ByteArrayInputStream(bytes).use { bis ->
                val exif = ExifInterface(bis)
                extractExifTimestamp(exif)
            }
        } catch (_: Throwable) {
            null
        }
    }

    fun extractFromPfd(relativePath: String, pfd: ParcelFileDescriptor): Long? {
        val ext = extensionOf(relativePath)
        if (IMAGE_EXTENSIONS.contains(ext)) {
            return try {
                val exif = ExifInterface(pfd.fileDescriptor)
                extractExifTimestamp(exif)
            } catch (_: Throwable) {
                null
            }
        }
        if (VIDEO_EXTENSIONS.contains(ext)) {
            val retriever = MediaMetadataRetriever()
            return try {
                retriever.setDataSource(pfd.fileDescriptor)
                val rawDate = retriever.extractMetadata(MediaMetadataRetriever.METADATA_KEY_DATE)
                parseVideoDateString(rawDate)
            } catch (_: Throwable) {
                null
            } finally {
                try {
                    retriever.release()
                } catch (_: Throwable) {
                }
            }
        }
        return null
    }

    private fun extractImageExifFromFile(file: File): Long? {
        return try {
            val exif = try {
                ExifInterface(file.absolutePath)
            } catch (_: Throwable) {
                FileInputStream(file).use { fis -> ExifInterface(fis) }
            }
            extractExifTimestamp(exif)
        } catch (_: Throwable) {
            null
        }
    }

    private fun extractExifTimestamp(exif: ExifInterface): Long? {
        // Priority: DateTimeOriginal > DateTimeDigitized > DateTime
        val candidates = listOf(
            Triple(
                exif.getAttribute(ExifInterface.TAG_DATETIME_ORIGINAL),
                exif.getAttribute("OffsetTimeOriginal"),
                exif.getAttribute(ExifInterface.TAG_SUBSEC_TIME_ORIGINAL)
            ),
            Triple(
                exif.getAttribute(ExifInterface.TAG_DATETIME_DIGITIZED),
                exif.getAttribute("OffsetTimeDigitized"),
                exif.getAttribute(ExifInterface.TAG_SUBSEC_TIME_DIGITIZED)
            ),
            Triple(
                exif.getAttribute(ExifInterface.TAG_DATETIME),
                exif.getAttribute("OffsetTime"),
                exif.getAttribute(ExifInterface.TAG_SUBSEC_TIME)
            )
        )
        for ((dt, offset, subsec) in candidates) {
            val parsed = parseExifDateTime(dt, offset, subsec)
            if (parsed != null && isReasonableTimestamp(parsed)) {
                return parsed
            }
        }
        return null
    }

    private fun parseExifDateTime(raw: String?, offsetRaw: String?, subsecRaw: String?): Long? {
        val text = raw?.trim() ?: return null
        if (text.length < 19 || text.startsWith("0000")) return null
        val normalized = text.replace('-', ':').take(19)
        val tz = resolveOffsetTimeZone(offsetRaw) ?: TimeZone.getDefault()
        return try {
            val fmt = SimpleDateFormat("yyyy:MM:dd HH:mm:ss", Locale.US).apply {
                isLenient = false
                timeZone = tz
            }
            val base = fmt.parse(normalized)?.time ?: return null
            val subMs = parseSubSecMillis(subsecRaw)
            base + subMs
        } catch (_: Throwable) {
            null
        }
    }

    private fun resolveOffsetTimeZone(offsetRaw: String?): TimeZone? {
        val s = offsetRaw?.trim() ?: return null
        if (s.isEmpty()) return null
        if (s.equals("Z", ignoreCase = true)) return TimeZone.getTimeZone("UTC")
        if ((s.startsWith("+") || s.startsWith("-")) && s.length >= 5) {
            val formatted = if (s.length == 5 && !s.contains(":")) {
                "${s.substring(0, 3)}:${s.substring(3, 5)}"
            } else {
                s.take(6)
            }
            return TimeZone.getTimeZone("GMT$formatted")
        }
        return null
    }

    private fun parseSubSecMillis(subsecRaw: String?): Long {
        val digits = subsecRaw?.trim()?.filter { it.isDigit() } ?: return 0L
        if (digits.isEmpty()) return 0L
        val padded = when {
            digits.length >= 3 -> digits.substring(0, 3)
            digits.length == 2 -> "${digits}0"
            else -> "${digits}00"
        }
        return padded.toLongOrNull()?.coerceIn(0L, 999L) ?: 0L
    }

    private fun extractVideoCaptureFromFile(file: File, ext: String): Long? {
        val retriever = MediaMetadataRetriever()
        val fromRetriever = try {
            retriever.setDataSource(file.absolutePath)
            val rawDate = retriever.extractMetadata(MediaMetadataRetriever.METADATA_KEY_DATE)
            parseVideoDateString(rawDate)
        } catch (_: Throwable) {
            null
        } finally {
            try {
                retriever.release()
            } catch (_: Throwable) {
            }
        }
        if (fromRetriever != null && isReasonableTimestamp(fromRetriever)) {
            return fromRetriever
        }
        if (ISO_BMFF_EXTENSIONS.contains(ext)) {
            val fromAtom = extractIsoBmffMvhdCreationTime(file)
            if (fromAtom != null && isReasonableTimestamp(fromAtom)) {
                return fromAtom
            }
        }
        return null
    }

    private fun parseVideoDateString(raw: String?): Long? {
        val text = raw?.trim() ?: return null
        if (text.isEmpty() || text.startsWith("0000") || text.startsWith("1904")) return null

        val patterns = listOf(
            "yyyyMMdd'T'HHmmss.SSS'Z'" to TimeZone.getTimeZone("UTC"),
            "yyyyMMdd'T'HHmmss'Z'" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ss'Z'" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ss.SSSZ" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ssZ" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ss.SSSXXX" to TimeZone.getTimeZone("UTC"),
            "yyyy-MM-dd'T'HH:mm:ssXXX" to TimeZone.getTimeZone("UTC"),
            "yyyyMMdd'T'HHmmss" to TimeZone.getDefault(),
            "yyyy-MM-dd'T'HH:mm:ss" to TimeZone.getDefault(),
            "yyyy-MM-dd HH:mm:ss" to TimeZone.getDefault(),
            "yyyy:MM:dd HH:mm:ss" to TimeZone.getDefault()
        )

        // Normalize trailing timezone like +0900 vs +09:00 and strip fractional seconds >3 digits
        val cleaned = text.replace(Regex("(\\.\\d{3})\\d+"), "$1")
        for ((pattern, tz) in patterns) {
            try {
                val fmt = SimpleDateFormat(pattern, Locale.US).apply {
                    isLenient = false
                    timeZone = tz
                }
                val parsed = fmt.parse(cleaned)?.time ?: continue
                if (isReasonableTimestamp(parsed)) return parsed
            } catch (_: Throwable) {
            }
        }
        return null
    }

    /**
     * Lightweight ISO BMFF (MP4/MOV/3GP/M4V) top-level atom scanner that jumps directly over
     * mdat payload boxes to read moov -> mvhd creation_time in sub-millisecond time.
     */
    private fun extractIsoBmffMvhdCreationTime(file: File): Long? {
        return try {
            RandomAccessFile(file, "r").use { raf ->
                val fileLen = raf.length()
                val header = ByteArray(16)
                var pos = 0L
                var atomCount = 0
                while (pos + 8L <= fileLen && atomCount < 64) {
                    atomCount++
                    raf.seek(pos)
                    if (raf.read(header, 0, 8) < 8) break
                    val size32 = readUInt32Be(header, 0)
                    val type = String(header, 4, 4, Charsets.US_ASCII)
                    var headerSize = 8L
                    var atomSize = size32
                    if (atomSize == 1L) {
                        if (pos + 16L > fileLen || raf.read(header, 8, 8) < 8) break
                        atomSize = readInt64Be(header, 8)
                        headerSize = 16L
                    } else if (atomSize == 0L) {
                        atomSize = fileLen - pos
                    }
                    if (atomSize < headerSize || pos + atomSize > fileLen) break

                    if (type == "moov") {
                        return parseMvhdInsideMoov(raf, pos + headerSize, pos + atomSize)
                    }
                    pos += atomSize
                }
                null
            }
        } catch (_: Throwable) {
            null
        }
    }

    private fun parseMvhdInsideMoov(raf: RandomAccessFile, start: Long, end: Long): Long? {
        val header = ByteArray(16)
        var pos = start
        var childCount = 0
        while (pos + 8L <= end && childCount < 64) {
            childCount++
            raf.seek(pos)
            if (raf.read(header, 0, 8) < 8) break
            val size32 = readUInt32Be(header, 0)
            val type = String(header, 4, 4, Charsets.US_ASCII)
            var headerSize = 8L
            var atomSize = size32
            if (atomSize == 1L) {
                if (pos + 16L > end || raf.read(header, 8, 8) < 8) break
                atomSize = readInt64Be(header, 8)
                headerSize = 16L
            } else if (atomSize == 0L) {
                atomSize = end - pos
            }
            if (atomSize < headerSize || pos + atomSize > end) break

            if (type == "mvhd") {
                val bodyStart = pos + headerSize
                if (bodyStart + 12L > end) return null
                raf.seek(bodyStart)
                val mvhd = ByteArray(20)
                val toRead = (end - bodyStart).coerceAtMost(20L).toInt()
                if (raf.read(mvhd, 0, toRead) < 12) return null
                val version = mvhd[0].toInt() and 0xFF
                val creationSecMac = if (version == 1) {
                    if (toRead < 12) return null
                    readInt64Be(mvhd, 4)
                } else {
                    readUInt32Be(mvhd, 4)
                }
                if (creationSecMac <= MAC_TO_UNIX_EPOCH_OFFSET_SEC) return null
                val unixMs = (creationSecMac - MAC_TO_UNIX_EPOCH_OFFSET_SEC) * 1000L
                return if (isReasonableTimestamp(unixMs)) unixMs else null
            }
            pos += atomSize
        }
        return null
    }

    private fun readUInt32Be(buf: ByteArray, offset: Int): Long {
        return ((buf[offset].toLong() and 0xFFL) shl 24) or
            ((buf[offset + 1].toLong() and 0xFFL) shl 16) or
            ((buf[offset + 2].toLong() and 0xFFL) shl 8) or
            (buf[offset + 3].toLong() and 0xFFL)
    }

    private fun readInt64Be(buf: ByteArray, offset: Int): Long {
        return (readUInt32Be(buf, offset) shl 32) or readUInt32Be(buf, offset + 4)
    }
}
