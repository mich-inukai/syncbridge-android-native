package com.syncbridge.nativeapp.sync

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.wifi.WifiManager
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import android.util.Log
import androidx.core.app.NotificationCompat
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Keeps CPU, Wi-Fi radio, and WebSocket / SAF I/O pipelines active without OS throttling
 * during large multi-GB folder transfers.
 *
 * Uses startService() when called from the foreground (promoting to foreground in onStartCommand)
 * and only falls back to startForegroundService() when the app is backgrounded. Also coordinates
 * stop() vs onStartCommand() so stopService()/stopSelf() never cancels an unpromoted
 * startForegroundService() record on Android 12-15 (which throws
 * ForegroundServiceDidNotStartInTimeException).
 */
class SyncForegroundService : Service() {
    companion object {
        private const val TAG = "SyncForegroundService"
        private const val CHANNEL_ID = "syncbridge_transfer_channel"
        private const val NOTIF_ID = 4001
        private const val EXTRA_STATUS = "status_text"
        private const val EXTRA_FGS_CONTRACT = "fgs_contract"

        private val stateLock = Any()
        private val stopRequested = AtomicBoolean(false)
        private val fgsContractPending = AtomicBoolean(false)
        private val foregroundEntered = AtomicBoolean(false)
        private val serviceRunning = AtomicBoolean(false)

        fun startOrUpdate(context: Context, statusText: String) {
            try {
                val intent = Intent(context, SyncForegroundService::class.java).apply {
                    putExtra(EXTRA_STATUS, statusText)
                }
                var started = false
                synchronized(stateLock) {
                    stopRequested.set(false)
                    // Prefer startService() when the app is in foreground: it avoids
                    // ForegroundServiceDidNotStartInTimeException if the transfer finishes
                    // or cancels milliseconds later, while onStartCommand() still promotes
                    // the service to a foreground service for long background transfers.
                    try {
                        intent.putExtra(EXTRA_FGS_CONTRACT, false)
                        context.startService(intent)
                        started = true
                    } catch (e: IllegalStateException) {
                        // App is in the background on Android 8+: must use startForegroundService().
                        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                            intent.putExtra(EXTRA_FGS_CONTRACT, true)
                            fgsContractPending.set(true)
                            context.startForegroundService(intent)
                            started = true
                        } else {
                            Log.w(TAG, "startService failed: ${e.message}")
                        }
                    } catch (t: Throwable) {
                        Log.w(TAG, "startService error: ${t.message}")
                    }
                    if (started) {
                        serviceRunning.set(true)
                    }
                }
            } catch (t: Throwable) {
                fgsContractPending.set(false)
                Log.w(TAG, "startOrUpdate ignored: ${t.message}")
            }
        }

        fun stop(context: Context) {
            try {
                synchronized(stateLock) {
                    stopRequested.set(true)
                    // If startForegroundService() was called and onStartCommand() has NOT yet
                    // executed startForeground(), DO NOT call stopService() here — Android 12-15
                    // will throw ForegroundServiceDidNotStartInTimeException on the main thread.
                    // onStartCommand() will fulfill startForeground() and immediately stop itself.
                    if (fgsContractPending.get() && !foregroundEntered.get()) {
                        return
                    }
                    if (!serviceRunning.get() && !foregroundEntered.get()) {
                        return
                    }
                    serviceRunning.set(false)
                    foregroundEntered.set(false)
                    fgsContractPending.set(false)
                    context.stopService(Intent(context, SyncForegroundService::class.java))
                }
            } catch (t: Throwable) {
                Log.w(TAG, "stop ignored: ${t.message}")
            }
        }
    }

    private var wakeLock: PowerManager.WakeLock? = null
    private var wifiLock: WifiManager.WifiLock? = null

    override fun onCreate() {
        super.onCreate()
        ensureChannel()
        try {
            val pm = getSystemService(Context.POWER_SERVICE) as? PowerManager
            wakeLock = pm?.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "SyncBridge::TransferWakeLock")?.apply {
                setReferenceCounted(false)
                acquire(60 * 60 * 1000L)
            }
        } catch (_: Throwable) {
        }
        try {
            val wm = applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
            val mode = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                WifiManager.WIFI_MODE_FULL_LOW_LATENCY
            } else {
                @Suppress("DEPRECATION")
                WifiManager.WIFI_MODE_FULL_HIGH_PERF
            }
            wifiLock = wm?.createWifiLock(mode, "SyncBridge::TransferWifiLock")?.apply {
                setReferenceCounted(false)
                acquire()
            }
        } catch (_: Throwable) {
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        val text = intent?.getStringExtra(EXTRA_STATUS) ?: "ファイル同期パイプライン稼働中..."
        val needsFgsContract = intent?.getBooleanExtra(EXTRA_FGS_CONTRACT, false) == true || fgsContractPending.get()

        val shouldStopNow: Boolean
        val promoted: Boolean
        synchronized(stateLock) {
            shouldStopNow = stopRequested.get()
            promoted = if (needsFgsContract || !shouldStopNow) {
                tryPromoteForeground(text)
            } else {
                false
            }
            if (promoted) {
                foregroundEntered.set(true)
                fgsContractPending.set(false)
            } else if (needsFgsContract) {
                // Avoid leaving the contract flag stuck forever even if promotion failed.
                fgsContractPending.set(false)
            }
            if (shouldStopNow) {
                serviceRunning.set(false)
                foregroundEntered.set(false)
            }
        }

        if (shouldStopNow) {
            try {
                if (promoted) {
                    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
                        stopForeground(STOP_FOREGROUND_REMOVE)
                    } else {
                        @Suppress("DEPRECATION")
                        stopForeground(true)
                    }
                }
            } catch (_: Throwable) {
            }
            stopSelf(startId)
            return START_NOT_STICKY
        }

        return START_NOT_STICKY
    }

    private fun tryPromoteForeground(text: String): Boolean {
        return try {
            ensureChannel()
            val notification = buildNotification(text)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                startForeground(NOTIF_ID, notification, ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC)
            } else {
                startForeground(NOTIF_ID, notification)
            }
            true
        } catch (t: Throwable) {
            Log.w(TAG, "startForeground failed (continuing without FGS): ${t.javaClass.simpleName}: ${t.message}")
            false
        }
    }

    override fun onDestroy() {
        synchronized(stateLock) {
            serviceRunning.set(false)
            foregroundEntered.set(false)
            fgsContractPending.set(false)
        }
        try {
            wakeLock?.takeIf { it.isHeld }?.release()
        } catch (_: Throwable) {
        }
        try {
            wifiLock?.takeIf { it.isHeld }?.release()
        } catch (_: Throwable) {
        }
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun ensureChannel() {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                val nm = getSystemService(NotificationManager::class.java) ?: return
                val channel = NotificationChannel(
                    CHANNEL_ID,
                    "SyncBridge バックアップ転送",
                    NotificationManager.IMPORTANCE_LOW
                )
                nm.createNotificationChannel(channel)
            }
        } catch (_: Throwable) {
        }
    }

    private fun buildNotification(contentText: String): Notification {
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle("SyncBridge Native")
            .setContentText(contentText)
            .setSmallIcon(android.R.drawable.stat_sys_download)
            .setOngoing(true)
            .build()
    }
}
