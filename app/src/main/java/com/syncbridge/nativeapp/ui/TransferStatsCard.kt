package com.syncbridge.nativeapp.ui

import android.graphics.Paint
import android.graphics.Typeface
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.gestures.detectHorizontalDragGestures
import androidx.compose.foundation.gestures.detectTapGestures
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ExperimentalLayoutApi
import androidx.compose.foundation.layout.FlowRow
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.graphics.Brush
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.Path
import androidx.compose.ui.graphics.PathEffect
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.StrokeJoin
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.nativeCanvas
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextDecoration
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.syncbridge.nativeapp.protocol.TransferStatPoint
import com.syncbridge.nativeapp.sync.SyncUiState
import java.util.Locale
import kotlin.math.abs
import kotlin.math.ceil
import kotlin.math.max

private const val WINDOW_SECONDS = 600

private data class ChartPointCoord(
    val pt: TransferStatPoint,
    val px: Float,
    val pyTransfer: Float,
    val pyRead: Float,
    val pyWrite: Float,
    val pyBytes: Float
)

@OptIn(ExperimentalLayoutApi::class)
@Composable
fun TransferStatsCard(state: SyncUiState) {
    var showTransfer by remember { mutableStateOf(true) }
    var showRead by remember { mutableStateOf(true) }
    var showWrite by remember { mutableStateOf(true) }
    var showBytes by remember { mutableStateOf(true) }
    var hoveredIndex by remember { mutableStateOf<Int?>(null) }

    val history = state.transferStats
    val latestPoint = history.lastOrNull()
    val isRunning = state.isBusy

    val currentTransferSpeed = if (isRunning) {
        if (state.writePaused) 0L else state.speedBps
    } else {
        latestPoint?.speedBytesPerSec ?: state.speedBps
    }
    val currentReadSpeed = if (isRunning) {
        state.readSpeedBps
    } else {
        latestPoint?.readBytesPerSec ?: state.readSpeedBps
    }
    val currentWriteSpeed = if (isRunning) {
        state.writeSpeedBps
    } else {
        latestPoint?.writeBytesPerSec ?: state.writeSpeedBps
    }
    val currentTransferred = if (isRunning) {
        state.transferredBytes
    } else {
        latestPoint?.transferredBytes ?: state.transferredBytes
    }

    val elapsedMs = if (isRunning && state.transferElapsedMs > 0L) {
        state.transferElapsedMs
    } else if (latestPoint != null) {
        latestPoint.elapsedSec * 1000L
    } else {
        state.transferElapsedMs
    }

    val maxElapsedSec = max(
        (elapsedMs / 1000.0),
        history.maxOfOrNull { it.elapsedSec.toDouble() } ?: 0.0
    )
    val xMaxSec = max(10, ceil(maxElapsedSec).toInt())
    val xMinSec = max(0, xMaxSec - WINDOW_SECONDS)
    val windowPoints = remember(history, xMinSec) {
        history.filter { it.elapsedSec >= xMinSec }
    }

    var peakTransfer = currentTransferSpeed
    var peakRead = currentReadSpeed
    var peakWrite = currentWriteSpeed
    var peakBytes = currentTransferred
    var sumTransfer = 0L
    var sumRead = 0L
    var sumWrite = 0L
    for (pt in windowPoints) {
        if (pt.speedBytesPerSec > peakTransfer) peakTransfer = pt.speedBytesPerSec
        if (pt.readBytesPerSec > peakRead) peakRead = pt.readBytesPerSec
        if (pt.writeBytesPerSec > peakWrite) peakWrite = pt.writeBytesPerSec
        if (pt.transferredBytes > peakBytes) peakBytes = pt.transferredBytes
        sumTransfer += pt.speedBytesPerSec
        sumRead += pt.readBytesPerSec
        sumWrite += pt.writeBytesPerSec
    }
    val count = windowPoints.size
    val avgTransfer = if (count > 0) sumTransfer / count else 0L
    val avgRead = if (count > 0) sumRead / count else 0L
    val avgWrite = if (count > 0) sumWrite / count else 0L

    val peakVisibleSpeed = maxOf(
        if (showTransfer) peakTransfer else 0L,
        if (showRead) peakRead else 0L,
        if (showWrite) peakWrite else 0L
    )
    val yMaxSpeed = niceCeilBytes((peakVisibleSpeed * 1.15).toLong(), 1024L * 1024L)
    val yMaxBytes = niceCeilBytes((peakBytes * 1.08).toLong(), 1024L * 1024L)

    val safeHovered = hoveredIndex?.takeIf { it in windowPoints.indices }
    val hoveredPoint = safeHovered?.let { windowPoints[it] }

    Card(colors = CardDefaults.cardColors(containerColor = Color.White)) {
        Column(modifier = Modifier.fillMaxWidth()) {
            // Header
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(horizontal = 14.dp, vertical = 10.dp),
                verticalArrangement = Arrangement.spacedBy(2.dp)
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        text = "転送・読込・書込 統合統計グラフ",
                        fontWeight = FontWeight.Bold,
                        fontSize = 14.sp,
                        color = Color(0xFF0F172A)
                    )
                    Text(
                        text = "2秒間隔 · 過去10分",
                        fontSize = 10.sp,
                        color = Color(0xFF64748B)
                    )
                }
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        text = if (hoveredPoint != null) {
                            "${formatAxisDuration(hoveredPoint.elapsedSec)} · 転送 ${formatStatBytes(hoveredPoint.speedBytesPerSec)}/s · 読込 ${formatStatBytes(hoveredPoint.readBytesPerSec)}/s · 書込 ${formatStatBytes(hoveredPoint.writeBytesPerSec)}/s · 累積 ${formatStatBytes(hoveredPoint.transferredBytes)}"
                        } else if (isRunning) {
                            "計測中 (${formatDurationJa(elapsedMs)} · ${windowPoints.size}pt)"
                        } else if (windowPoints.isNotEmpty()) {
                            "完了 (${formatDurationJa(elapsedMs)} · ${windowPoints.size}pt)"
                        } else {
                            "待機中 (転送開始でリアルタイム描画)"
                        },
                        fontSize = 11.sp,
                        fontFamily = FontFamily.Monospace,
                        color = Color(0xFF475569),
                        maxLines = 2,
                        overflow = TextOverflow.Ellipsis,
                        modifier = Modifier.weight(1f)
                    )
                    if (hoveredPoint != null) {
                        Spacer(Modifier.width(8.dp))
                        Text(
                            text = "解除",
                            fontSize = 11.sp,
                            color = Color(0xFF2563EB),
                            modifier = Modifier.clickable { hoveredIndex = null }
                        )
                    }
                }
            }

            HorizontalDivider(color = Color(0xFFE2E8F0))

            // 4-Cell KPI Summary Grid (2x2)
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .background(Color(0xFFF8FAFC))
            ) {
                Row(modifier = Modifier.fillMaxWidth()) {
                    KpiCell(
                        modifier = Modifier.weight(1f),
                        title = "転送速度 (左軸)",
                        value = "${formatStatBytes(currentTransferSpeed)}/s",
                        sub = "最大 ${formatStatBytes(peakTransfer)}/s · 平均 ${formatStatBytes(avgTransfer)}/s",
                        valueColor = Color(0xFF1D4ED8)
                    )
                    Box(
                        modifier = Modifier
                            .width(1.dp)
                            .height(62.dp)
                            .background(Color(0xFFE2E8F0))
                    )
                    KpiCell(
                        modifier = Modifier.weight(1f),
                        title = "読み込み速度 (左軸)",
                        value = "${formatStatBytes(currentReadSpeed)}/s",
                        sub = "最大 ${formatStatBytes(peakRead)}/s · 平均 ${formatStatBytes(avgRead)}/s",
                        valueColor = Color(0xFFB45309)
                    )
                }
                HorizontalDivider(color = Color(0xFFE2E8F0))
                Row(modifier = Modifier.fillMaxWidth()) {
                    KpiCell(
                        modifier = Modifier.weight(1f),
                        title = "書き込み速度 (左軸)",
                        value = "${formatStatBytes(currentWriteSpeed)}/s",
                        sub = "最大 ${formatStatBytes(peakWrite)}/s · 平均 ${formatStatBytes(avgWrite)}/s",
                        valueColor = Color(0xFF6D28D9)
                    )
                    Box(
                        modifier = Modifier
                            .width(1.dp)
                            .height(62.dp)
                            .background(Color(0xFFE2E8F0))
                    )
                    KpiCell(
                        modifier = Modifier.weight(1f),
                        title = "累積データ転送量 (右軸)",
                        value = formatStatBytes(currentTransferred),
                        sub = if (state.totalBytesToCopy > 0L) {
                            "対象 ${formatStatBytes(state.totalBytesToCopy)} · ${formatDurationJa(elapsedMs)}"
                        } else {
                            "経過 ${formatDurationJa(elapsedMs)}"
                        },
                        valueColor = Color(0xFF047857)
                    )
                }
            }

            HorizontalDivider(color = Color(0xFFE2E8F0))

            // Interactive Series Legend & Dual-Axis Chart
            Column(
                modifier = Modifier
                    .fillMaxWidth()
                    .padding(12.dp),
                verticalArrangement = Arrangement.spacedBy(8.dp)
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    FlowRow(
                        horizontalArrangement = Arrangement.spacedBy(10.dp),
                        verticalArrangement = Arrangement.spacedBy(4.dp),
                        modifier = Modifier.weight(1f)
                    ) {
                        LegendToggleChip(
                            label = "転送速度",
                            color = Color(0xFF2563EB),
                            visible = showTransfer,
                            onClick = { showTransfer = !showTransfer }
                        )
                        LegendToggleChip(
                            label = "読込速度",
                            color = Color(0xFFD97706),
                            visible = showRead,
                            onClick = { showRead = !showRead }
                        )
                        LegendToggleChip(
                            label = "書込速度",
                            color = Color(0xFF7C3AED),
                            visible = showWrite,
                            onClick = { showWrite = !showWrite }
                        )
                        LegendToggleChip(
                            label = "累積転送量(右軸)",
                            color = Color(0xFF059669),
                            visible = showBytes,
                            onClick = { showBytes = !showBytes }
                        )
                    }
                    Text(
                        text = "${formatAxisDuration(xMinSec)}–${formatAxisDuration(xMaxSec)}",
                        fontSize = 10.sp,
                        fontFamily = FontFamily.Monospace,
                        color = Color(0xFF64748B)
                    )
                }

                DualAxisLineChart(
                    points = windowPoints,
                    xMinSec = xMinSec,
                    xMaxSec = xMaxSec,
                    yMaxSpeed = yMaxSpeed,
                    yMaxBytes = yMaxBytes,
                    showTransfer = showTransfer,
                    showRead = showRead,
                    showWrite = showWrite,
                    showBytes = showBytes,
                    hoveredIndex = safeHovered,
                    onHoverIndex = { hoveredIndex = it }
                )
            }
        }
    }
}

@Composable
private fun KpiCell(
    modifier: Modifier,
    title: String,
    value: String,
    sub: String,
    valueColor: Color
) {
    Column(
        modifier = modifier.padding(horizontal = 10.dp, vertical = 8.dp),
        verticalArrangement = Arrangement.spacedBy(2.dp)
    ) {
        Text(title, fontSize = 10.sp, color = Color(0xFF64748B), maxLines = 1, overflow = TextOverflow.Ellipsis)
        Text(
            text = value,
            fontSize = 14.sp,
            fontWeight = FontWeight.Bold,
            fontFamily = FontFamily.Monospace,
            color = valueColor,
            maxLines = 1,
            overflow = TextOverflow.Ellipsis
        )
        Text(
            text = sub,
            fontSize = 10.sp,
            fontFamily = FontFamily.Monospace,
            color = Color(0xFF64748B),
            maxLines = 1,
            overflow = TextOverflow.Ellipsis
        )
    }
}

@Composable
private fun LegendToggleChip(
    label: String,
    color: Color,
    visible: Boolean,
    onClick: () -> Unit
) {
    Row(
        modifier = Modifier
            .border(
                width = 1.dp,
                color = if (visible) color.copy(alpha = 0.35f) else Color(0xFFE2E8F0),
                shape = RoundedCornerShape(6.dp)
            )
            .background(
                if (visible) color.copy(alpha = 0.08f) else Color(0xFFF8FAFC),
                RoundedCornerShape(6.dp)
            )
            .clickable(onClick = onClick)
            .padding(horizontal = 7.dp, vertical = 3.dp),
        verticalAlignment = Alignment.CenterVertically,
        horizontalArrangement = Arrangement.spacedBy(5.dp)
    ) {
        Box(
            modifier = Modifier
                .width(10.dp)
                .height(2.5.dp)
                .background(if (visible) color else Color(0xFF94A3B8))
        )
        Text(
            text = label,
            fontSize = 10.sp,
            fontWeight = if (visible) FontWeight.SemiBold else FontWeight.Normal,
            color = if (visible) Color(0xFF0F172A) else Color(0xFF94A3B8),
            textDecoration = if (visible) TextDecoration.None else TextDecoration.LineThrough
        )
    }
}

@Composable
private fun DualAxisLineChart(
    points: List<TransferStatPoint>,
    xMinSec: Int,
    xMaxSec: Int,
    yMaxSpeed: Long,
    yMaxBytes: Long,
    showTransfer: Boolean,
    showRead: Boolean,
    showWrite: Boolean,
    showBytes: Boolean,
    hoveredIndex: Int?,
    onHoverIndex: (Int?) -> Unit
) {
    val spanSec = max(1, xMaxSec - xMinSec).toFloat()
    val safeYSpeed = max(1L, yMaxSpeed).toFloat()
    val safeYBytes = max(1L, yMaxBytes).toFloat()

    val dashEffect = remember { PathEffect.dashPathEffect(floatArrayOf(8f, 8f), 0f) }

    Canvas(
        modifier = Modifier
            .fillMaxWidth()
            .height(215.dp)
            .pointerInput(points, xMinSec, xMaxSec) {
                detectTapGestures { offset ->
                    if (points.isEmpty()) return@detectTapGestures
                    val padLeftPx = 56.dp.toPx()
                    val padRightPx = 56.dp.toPx()
                    val plotW = (size.width - padLeftPx - padRightPx).coerceAtLeast(1f)
                    val idx = findClosestPointIndex(offset.x, points, xMinSec, spanSec, padLeftPx, plotW)
                    onHoverIndex(if (hoveredIndex == idx) null else idx)
                }
            }
            .pointerInput(points, xMinSec, xMaxSec) {
                detectHorizontalDragGestures(
                    onDragStart = { offset ->
                        if (points.isEmpty()) return@detectHorizontalDragGestures
                        val padLeftPx = 56.dp.toPx()
                        val padRightPx = 56.dp.toPx()
                        val plotW = (size.width - padLeftPx - padRightPx).coerceAtLeast(1f)
                        onHoverIndex(findClosestPointIndex(offset.x, points, xMinSec, spanSec, padLeftPx, plotW))
                    },
                    onHorizontalDrag = { change, _ ->
                        if (points.isEmpty()) return@onHorizontalDragGestures
                        val padLeftPx = 56.dp.toPx()
                        val padRightPx = 56.dp.toPx()
                        val plotW = (size.width - padLeftPx - padRightPx).coerceAtLeast(1f)
                        onHoverIndex(
                            findClosestPointIndex(change.position.x, points, xMinSec, spanSec, padLeftPx, plotW)
                        )
                    }
                )
            }
    ) {
        val padLeft = 56.dp.toPx()
        val padRight = 56.dp.toPx()
        val padTop = 18.dp.toPx()
        val padBottom = 22.dp.toPx()
        val plotW = (size.width - padLeft - padRight).coerceAtLeast(1f)
        val plotH = (size.height - padTop - padBottom).coerceAtLeast(1f)

        val textSizePx = 9.5.sp.toPx()
        val leftHeaderPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#475569")
            textSize = textSizePx
            textAlign = Paint.Align.RIGHT
            typeface = Typeface.DEFAULT_BOLD
        }
        val rightHeaderPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#059669")
            textSize = textSizePx
            textAlign = Paint.Align.LEFT
            typeface = Typeface.DEFAULT_BOLD
        }
        val leftLabelPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#475569")
            textSize = textSizePx
            textAlign = Paint.Align.RIGHT
            typeface = Typeface.MONOSPACE
        }
        val rightLabelPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#059669")
            textSize = textSizePx
            textAlign = Paint.Align.LEFT
            typeface = Typeface.MONOSPACE
        }
        val xLabelPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#64748B")
            textSize = textSizePx
            typeface = Typeface.MONOSPACE
        }
        val emptyMsgPaint = Paint(Paint.ANTI_ALIAS_FLAG).apply {
            color = android.graphics.Color.parseColor("#94A3B8")
            textSize = 10.5.sp.toPx()
            textAlign = Paint.Align.CENTER
        }

        // Axis headers
        drawContext.canvas.nativeCanvas.drawText(
            "速度(/s)",
            padLeft - 4.dp.toPx(),
            10.dp.toPx(),
            leftHeaderPaint
        )
        drawContext.canvas.nativeCanvas.drawText(
            "累積量",
            size.width - padRight + 4.dp.toPx(),
            10.dp.toPx(),
            rightHeaderPaint
        )

        // Horizontal grid & Y-axis ticks (0, 0.5, 1.0)
        val ratios = listOf(0f, 0.5f, 1f)
        for (ratio in ratios) {
            val y = padTop + plotH - ratio * plotH
            drawLine(
                color = Color(0xFFE2E8F0),
                start = Offset(padLeft, y),
                end = Offset(size.width - padRight, y),
                strokeWidth = 1.dp.toPx(),
                pathEffect = if (ratio == 0f) null else dashEffect
            )
            val speedTick = (safeYSpeed * ratio).toLong()
            val bytesTick = (safeYBytes * ratio).toLong()
            drawContext.canvas.nativeCanvas.drawText(
                "${formatAxisBytes(speedTick)}/s",
                padLeft - 4.dp.toPx(),
                y + 3.dp.toPx(),
                leftLabelPaint
            )
            drawContext.canvas.nativeCanvas.drawText(
                formatAxisBytes(bytesTick),
                size.width - padRight + 4.dp.toPx(),
                y + 3.dp.toPx(),
                rightLabelPaint
            )
        }

        // X-axis ticks (0, 0.5, 1.0)
        for (ratio in ratios) {
            val sec = (xMinSec + spanSec * ratio).toInt()
            val x = padLeft + ratio * plotW
            xLabelPaint.textAlign = when (ratio) {
                0f -> Paint.Align.LEFT
                1f -> Paint.Align.RIGHT
                else -> Paint.Align.CENTER
            }
            drawContext.canvas.nativeCanvas.drawText(
                formatAxisDuration(sec),
                x,
                size.height - 4.dp.toPx(),
                xLabelPaint
            )
        }

        if (points.isEmpty()) {
            drawContext.canvas.nativeCanvas.drawText(
                "転送開始後、速度・読込・書込・累積量をリアルタイム描画",
                padLeft + plotW / 2f,
                padTop + plotH / 2f + 4.dp.toPx(),
                emptyMsgPaint
            )
            return@Canvas
        }

        val coords = points.map { pt ->
            val ratioX = ((pt.elapsedSec - xMinSec) / spanSec).coerceIn(0f, 1f)
            val px = padLeft + ratioX * plotW
            val pyTransfer = padTop + plotH - (pt.speedBytesPerSec.coerceAtLeast(0L).toFloat() / safeYSpeed).coerceIn(0f, 1f) * plotH
            val pyRead = padTop + plotH - (pt.readBytesPerSec.coerceAtLeast(0L).toFloat() / safeYSpeed).coerceIn(0f, 1f) * plotH
            val pyWrite = padTop + plotH - (pt.writeBytesPerSec.coerceAtLeast(0L).toFloat() / safeYSpeed).coerceIn(0f, 1f) * plotH
            val pyBytes = padTop + plotH - (pt.transferredBytes.coerceAtLeast(0L).toFloat() / safeYBytes).coerceIn(0f, 1f) * plotH
            ChartPointCoord(pt, px, pyTransfer, pyRead, pyWrite, pyBytes)
        }

        // 1. Cumulative bytes area + line (Right Y-Axis)
        if (showBytes) {
            if (coords.size > 1) {
                val linePath = Path()
                val areaPath = Path()
                val baseY = padTop + plotH
                coords.forEachIndexed { idx, c ->
                    if (idx == 0) {
                        linePath.moveTo(c.px, c.pyBytes)
                        areaPath.moveTo(c.px, baseY)
                        areaPath.lineTo(c.px, c.pyBytes)
                    } else {
                        linePath.lineTo(c.px, c.pyBytes)
                        areaPath.lineTo(c.px, c.pyBytes)
                    }
                }
                areaPath.lineTo(coords.last().px, baseY)
                areaPath.close()

                drawPath(
                    path = areaPath,
                    brush = Brush.verticalGradient(
                        colors = listOf(Color(0x26059669), Color(0x04059669)),
                        startY = padTop,
                        endY = baseY
                    )
                )
                drawPath(
                    path = linePath,
                    color = Color(0xFF059669),
                    style = Stroke(width = 2.2.dp.toPx(), cap = StrokeCap.Round, join = StrokeJoin.Round)
                )
            } else {
                drawCircle(
                    color = Color(0xFF059669),
                    radius = 3.5.dp.toPx(),
                    center = Offset(coords[0].px, coords[0].pyBytes)
                )
            }
        }

        // 2. Read speed (Left Y-Axis)
        if (showRead) {
            drawSeriesLine(coords, { it.pyRead }, Color(0xFFD97706), 1.75.dp.toPx())
        }

        // 3. Write speed (Left Y-Axis)
        if (showWrite) {
            drawSeriesLine(coords, { it.pyWrite }, Color(0xFF7C3AED), 1.75.dp.toPx())
        }

        // 4. Transfer speed (Left Y-Axis)
        if (showTransfer) {
            drawSeriesLine(coords, { it.pyTransfer }, Color(0xFF2563EB), 2.1.dp.toPx())
        }

        // Crosshair & markers for selected point
        val hc = hoveredIndex?.takeIf { it in coords.indices }?.let { coords[it] }
        if (hc != null) {
            drawLine(
                color = Color(0xFF94A3B8),
                start = Offset(hc.px, padTop),
                end = Offset(hc.px, padTop + plotH),
                strokeWidth = 1.dp.toPx(),
                pathEffect = dashEffect
            )
            if (showBytes) {
                drawHoverDot(Offset(hc.px, hc.pyBytes), Color(0xFF059669), 4.dp.toPx())
            }
            if (showRead) {
                drawHoverDot(Offset(hc.px, hc.pyRead), Color(0xFFD97706), 3.5.dp.toPx())
            }
            if (showWrite) {
                drawHoverDot(Offset(hc.px, hc.pyWrite), Color(0xFF7C3AED), 3.5.dp.toPx())
            }
            if (showTransfer) {
                drawHoverDot(Offset(hc.px, hc.pyTransfer), Color(0xFF2563EB), 4.dp.toPx())
            }
        }
    }
}

private fun androidx.compose.ui.graphics.drawscope.DrawScope.drawSeriesLine(
    coords: List<ChartPointCoord>,
    ySelector: (ChartPointCoord) -> Float,
    color: Color,
    strokeWidthPx: Float
) {
    if (coords.size > 1) {
        val path = Path()
        coords.forEachIndexed { idx, c ->
            val y = ySelector(c)
            if (idx == 0) path.moveTo(c.px, y) else path.lineTo(c.px, y)
        }
        drawPath(
            path = path,
            color = color,
            style = Stroke(width = strokeWidthPx, cap = StrokeCap.Round, join = StrokeJoin.Round)
        )
    } else if (coords.size == 1) {
        drawCircle(
            color = color,
            radius = 3.2.dp.toPx(),
            center = Offset(coords[0].px, ySelector(coords[0]))
        )
    }
}

private fun androidx.compose.ui.graphics.drawscope.DrawScope.drawHoverDot(
    center: Offset,
    ringColor: Color,
    radiusPx: Float
) {
    drawCircle(color = Color.White, radius = radiusPx, center = center)
    drawCircle(
        color = ringColor,
        radius = radiusPx,
        center = center,
        style = Stroke(width = 2.dp.toPx())
    )
}

private fun findClosestPointIndex(
    touchX: Float,
    points: List<TransferStatPoint>,
    xMinSec: Int,
    spanSec: Float,
    padLeft: Float,
    plotW: Float
): Int {
    var bestIdx = 0
    var bestDist = Float.MAX_VALUE
    points.forEachIndexed { idx, pt ->
        val ratioX = ((pt.elapsedSec - xMinSec) / spanSec).coerceIn(0f, 1f)
        val px = padLeft + ratioX * plotW
        val d = abs(px - touchX)
        if (d < bestDist) {
            bestDist = d
            bestIdx = idx
        }
    }
    return bestIdx
}

private fun niceCeilBytes(rawMax: Long, minFloor: Long): Long {
    val valLong = max(rawMax, minFloor)
    val units = longArrayOf(
        1024L,
        1024L * 1024L,
        1024L * 1024L * 1024L,
        1024L * 1024L * 1024L * 1024L
    )
    var baseUnit = 1L
    for (u in units) {
        if (valLong >= u) baseUnit = u
    }
    val scaled = valLong.toDouble() / baseUnit.toDouble()
    val steps = intArrayOf(1, 2, 4, 5, 8, 10, 15, 20, 25, 40, 50, 80, 100, 150, 200, 250, 500, 1000)
    for (st in steps) {
        if (st >= scaled) return st * baseUnit
    }
    return ceil(scaled / 100.0).toLong() * 100L * baseUnit
}

private fun formatAxisDuration(seconds: Int): String {
    val s = max(0, seconds)
    if (s < 60) return "${s}s"
    val m = s / 60
    val remS = s % 60
    if (m < 60) return "${m}m${String.format(Locale.US, "%02d", remS)}s"
    val h = m / 60
    val remM = m % 60
    return "${h}h${String.format(Locale.US, "%02d", remM)}m"
}

private fun formatDurationJa(ms: Long): String {
    val totalSec = (ms / 1000L).coerceAtLeast(0L)
    if (totalSec < 60L) return "${totalSec}秒"
    val m = totalSec / 60L
    val s = totalSec % 60L
    if (m < 60L) return "${m}分${s}秒"
    val h = m / 60L
    val remM = m % 60L
    return "${h}時間${remM}分"
}

private fun formatStatBytes(bytes: Long): String {
    if (bytes < 1024L) return "${bytes}B"
    val kb = bytes / 1024.0
    if (kb < 1024.0) return String.format(Locale.US, "%.1fKB", kb)
    val mb = kb / 1024.0
    if (mb < 1024.0) return String.format(Locale.US, "%.1fMB", mb)
    val gb = mb / 1024.0
    return String.format(Locale.US, "%.2fGB", gb)
}

private fun formatAxisBytes(bytes: Long): String {
    if (bytes == 0L) return "0B"
    if (bytes < 1024L) return "${bytes}B"
    val kb = bytes / 1024.0
    if (kb < 1024.0) return String.format(Locale.US, "%.0fK", kb)
    val mb = kb / 1024.0
    if (mb < 1024.0) return String.format(Locale.US, "%.0fM", mb)
    val gb = mb / 1024.0
    return String.format(Locale.US, "%.1fG", gb)
}
