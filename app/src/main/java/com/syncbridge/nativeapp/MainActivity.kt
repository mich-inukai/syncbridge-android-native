package com.syncbridge.nativeapp

import android.Manifest
import android.annotation.SuppressLint
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.Color
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.os.Message
import android.view.ViewGroup
import android.webkit.ConsoleMessage
import android.webkit.JavascriptInterface
import android.webkit.RenderProcessGoneDetail
import android.webkit.WebChromeClient
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import android.widget.FrameLayout
import android.widget.Toast
import androidx.activity.ComponentActivity
import androidx.activity.OnBackPressedCallback
import androidx.activity.result.contract.ActivityResultContracts
import androidx.core.content.ContextCompat
import androidx.core.view.ViewCompat
import androidx.core.view.WindowInsetsCompat
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.repeatOnLifecycle
import androidx.webkit.WebViewAssetLoader
import com.syncbridge.nativeapp.pipeline.StorageSafEngine
import com.syncbridge.nativeapp.protocol.LogLevel
import com.syncbridge.nativeapp.sync.SyncBridgeEngine
import com.syncbridge.nativeapp.sync.SyncUiState
import android.content.ComponentCallbacks2
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import org.json.JSONObject

class MainActivity : ComponentActivity() {
    companion object {
        private const val WEB_HOST = "appassets.androidplatform.net"
        private const val ENTRY_URL = "https://appassets.androidplatform.net/assets/web/index.html"
        private val crashHandlerInstalled = AtomicBoolean(false)
        @Volatile
        private var activeEngineRef: SyncBridgeEngine? = null
    }

    private lateinit var engine: SyncBridgeEngine
    private lateinit var rootContainer: FrameLayout
    private lateinit var webView: WebView
    @Volatile
    private var pageReady = false
    private var scheduledPushJob: Job? = null
    private var lastPushAt = 0L
    private var lastUrgentSignature = ""
    private var lastPickerLaunchAt = 0L
    @Volatile
    private var pendingFolderPickTarget = "left"
    private val snapshotExecutor = Executors.newSingleThreadExecutor { r ->
        Thread(r, "SyncBridge-Snapshot").apply { isDaemon = true }
    }
    private val pendingSnapshotState = AtomicReference<SyncUiState?>(null)
    private val snapshotPushInFlight = AtomicBoolean(false)
    private val latestSnapshotJson = AtomicReference<String>("")

    private val folderPickerLauncher = registerForActivityResult(
        ActivityResultContracts.OpenDocumentTree()
    ) { uri: Uri? ->
        val target = pendingFolderPickTarget
        pendingFolderPickTarget = "left"
        if (uri != null) {
            val rwFlags = Intent.FLAG_GRANT_READ_URI_PERMISSION or
                Intent.FLAG_GRANT_WRITE_URI_PERMISSION
            var rwGranted = false
            try {
                contentResolver.takePersistableUriPermission(uri, rwFlags)
                rwGranted = true
            } catch (_: Throwable) {
            }
            if (!rwGranted) {
                try {
                    contentResolver.takePersistableUriPermission(
                        uri,
                        Intent.FLAG_GRANT_READ_URI_PERMISSION
                    )
                } catch (_: Throwable) {
                }
            }
            if (target == "right") {
                engine.selectSecondaryFolderUri(uri)
            } else {
                engine.selectFolderUri(uri)
            }
        }
    }

    private val notificationPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) {}

    @SuppressLint("SetJavaScriptEnabled")
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        engine = SyncBridgeEngine(applicationContext)
        activeEngineRef = engine
        if (crashHandlerInstalled.compareAndSet(false, true)) {
            val prevHandler = Thread.getDefaultUncaughtExceptionHandler()
            Thread.setDefaultUncaughtExceptionHandler { thread, throwable ->
                try {
                    activeEngineRef?.recordCrashSync(thread.name, throwable)
                } catch (_: Throwable) {
                }
                prevHandler?.uncaughtException(thread, throwable)
            }
        }

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS)
                != PackageManager.PERMISSION_GRANTED
            ) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }

        rootContainer = FrameLayout(this).apply {
            setBackgroundColor(Color.parseColor("#F8FAFC"))
            layoutParams = ViewGroup.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.MATCH_PARENT
            )
        }

        val assetLoader = WebViewAssetLoader.Builder()
            .addPathHandler("/assets/", WebViewAssetLoader.AssetsPathHandler(this))
            .build()

        webView = createConfiguredWebView(assetLoader)
        rootContainer.addView(webView)
        ViewCompat.setOnApplyWindowInsetsListener(rootContainer) { view, windowInsets ->
            val insets = windowInsets.getInsets(
                WindowInsetsCompat.Type.systemBars() or WindowInsetsCompat.Type.displayCutout()
            )
            view.setPadding(insets.left, insets.top, insets.right, insets.bottom)
            windowInsets
        }
        setContentView(rootContainer)

        onBackPressedDispatcher.addCallback(this, object : OnBackPressedCallback(true) {
            override fun handleOnBackPressed() {
                if (::webView.isInitialized && webView.canGoBack()) {
                    webView.goBack()
                } else {
                    isEnabled = false
                    onBackPressedDispatcher.onBackPressed()
                }
            }
        })

        engine.onRuleTreeEvent = { eventJson ->
            runOnUiThread {
                if (::webView.isInitialized && !isDestroyed) {
                    val quoted = JSONObject.quote(eventJson)
                    webView.evaluateJavascript(
                        "window.__onSyncBridgeRuleTreeEvent && window.__onSyncBridgeRuleTreeEvent($quoted);",
                        null
                    )
                }
            }
        }

        lifecycleScope.launch {
            repeatOnLifecycle(Lifecycle.State.STARTED) {
                engine.uiState.collect { state ->
                    scheduleStatePush(state)
                }
            }
        }

        webView.loadUrl(ENTRY_URL)
    }

    private fun createConfiguredWebView(assetLoader: WebViewAssetLoader): WebView {
        return WebView(this).apply {
            layoutParams = FrameLayout.LayoutParams(
                FrameLayout.LayoutParams.MATCH_PARENT,
                FrameLayout.LayoutParams.MATCH_PARENT
            )
            setBackgroundColor(Color.parseColor("#F8FAFC"))
            settings.apply {
                javaScriptEnabled = true
                domStorageEnabled = true
                databaseEnabled = true
                allowFileAccess = false
                allowContentAccess = true
                useWideViewPort = true
                loadWithOverviewMode = true
                setSupportMultipleWindows(true)
                mixedContentMode = WebSettings.MIXED_CONTENT_NEVER_ALLOW
            }
            addJavascriptInterface(SyncBridgeJsBridge(), "SyncBridgeNative")

            webViewClient = object : WebViewClient() {
                private fun canonicalMimeType(path: String): String? {
                    val lower = path.lowercase()
                    return when {
                        lower.endsWith(".js") || lower.endsWith(".mjs") -> "text/javascript"
                        lower.endsWith(".css") -> "text/css"
                        lower.endsWith(".html") || lower.endsWith(".htm") -> "text/html"
                        lower.endsWith(".wasm") -> "application/wasm"
                        lower.endsWith(".svg") -> "image/svg+xml"
                        lower.endsWith(".png") -> "image/png"
                        lower.endsWith(".json") -> "application/json"
                        else -> null
                    }
                }

                override fun shouldInterceptRequest(
                    view: WebView?,
                    request: WebResourceRequest
                ): WebResourceResponse? {
                    val url = request.url
                    var response = assetLoader.shouldInterceptRequest(url)
                    if (response == null && url.host == WEB_HOST) {
                        val path = url.path ?: ""
                        val fallbackUrl = when {
                            path.startsWith("/assets/") && !path.startsWith("/assets/web/") ->
                                Uri.parse("https://$WEB_HOST/assets/web/${path.removePrefix("/assets/")}")
                            path == "/icon.svg" ||
                                path == "/apple-touch-icon.png" ||
                                path.startsWith("/pwa-") ->
                                Uri.parse("https://$WEB_HOST/assets/web$path")
                            else -> null
                        }
                        if (fallbackUrl != null) {
                            response = assetLoader.shouldInterceptRequest(fallbackUrl)
                        }
                    }
                    if (response != null) {
                        val canonicalMime = canonicalMimeType(url.path ?: "")
                        if (canonicalMime != null && (response.mimeType.isNullOrBlank() ||
                                response.mimeType == "application/octet-stream" ||
                                response.mimeType == "application/x-javascript")
                        ) {
                            response.mimeType = canonicalMime
                        }
                    }
                    return response
                }

                override fun shouldOverrideUrlLoading(
                    view: WebView?,
                    request: WebResourceRequest
                ): Boolean {
                    val uri = request.url
                    if (uri.host == WEB_HOST) return false
                    openExternalUri(uri)
                    return true
                }

                override fun onReceivedError(
                    view: WebView?,
                    request: WebResourceRequest?,
                    error: android.webkit.WebResourceError?
                ) {
                    super.onReceivedError(view, request, error)
                    if (request?.isForMainFrame == true) {
                        engine.appendLog(
                            LogLevel.ERROR,
                            "worker",
                            "WebView ページ読み込みエラー: ${error?.description ?: "unknown"}",
                            request.url?.toString()
                        )
                    }
                }

                override fun onReceivedHttpError(
                    view: WebView?,
                    request: WebResourceRequest?,
                    errorResponse: WebResourceResponse?
                ) {
                    super.onReceivedHttpError(view, request, errorResponse)
                    engine.appendLog(
                        LogLevel.ERROR,
                        "worker",
                        "WebView リソースHTTPエラー (${errorResponse?.statusCode ?: 0})",
                        request?.url?.toString()
                    )
                }

                override fun onPageFinished(view: WebView?, url: String?) {
                    super.onPageFinished(view, url)
                    pageReady = true
                    pushSnapshotNow(engine.uiState.value)
                }

                override fun onRenderProcessGone(
                    view: WebView?,
                    detail: RenderProcessGoneDetail?
                ): Boolean {
                    if (isFinishing || isDestroyed) return true
                    pageReady = false
                    val didCrash = detail?.didCrash() == true
                    engine.appendLog(
                        LogLevel.ERROR,
                        "worker",
                        "WebView レンダラープロセスが強制終了しました (didCrash=$didCrash)",
                        "UIを自動再構築します"
                    )
                    try {
                        rootContainer.removeView(view)
                        view?.destroy()
                    } catch (_: Throwable) {
                    }
                    webView = createConfiguredWebView(assetLoader)
                    rootContainer.addView(webView)
                    webView.loadUrl(ENTRY_URL)
                    return true
                }
            }

            webChromeClient = object : WebChromeClient() {
                override fun onConsoleMessage(consoleMessage: ConsoleMessage?): Boolean {
                    if (consoleMessage != null && consoleMessage.messageLevel() == ConsoleMessage.MessageLevel.ERROR) {
                        engine.appendLog(
                            LogLevel.ERROR,
                            "worker",
                            "WebView JSエラー: ${consoleMessage.message()}",
                            "${consoleMessage.sourceId()}:${consoleMessage.lineNumber()}"
                        )
                    }
                    return super.onConsoleMessage(consoleMessage)
                }

                override fun onCreateWindow(
                    view: WebView?,
                    isDialog: Boolean,
                    isUserGesture: Boolean,
                    resultMsg: Message?
                ): Boolean {
                    val result = view?.hitTestResult
                    val url = result?.extra
                    if (!url.isNullOrBlank()) {
                        openExternalUri(Uri.parse(url))
                    }
                    return false
                }
            }
        }
    }

    private fun launchFolderPickerSafe() {
        val now = System.currentTimeMillis()
        if (now - lastPickerLaunchAt < 400L) return
        lastPickerLaunchAt = now
        try {
            folderPickerLauncher.launch(null)
        } catch (t: Throwable) {
            Toast.makeText(
                this,
                "フォルダ選択画面を開けませんでした: ${t.message ?: "unknown"}",
                Toast.LENGTH_SHORT
            ).show()
        }
    }

    private fun openExternalUri(uri: Uri) {
        try {
            val intent = Intent(Intent.ACTION_VIEW, uri).apply {
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK)
            }
            startActivity(intent)
        } catch (_: Throwable) {
        }
    }

    private fun buildUrgentSignature(s: SyncUiState): String {
        return listOf(
            s.role.wireValue,
            s.deviceName,
            s.sessionId ?: "",
            s.discoveredPeers.size.toString(),
            s.incomingRequestId ?: "",
            s.outgoingRequestId ?: "",
            s.folderName,
            s.isScanning.toString(),
            s.isBusy.toString(),
            s.progressPhase,
            s.localFilesVersion.toString(),
            s.remoteFilesVersion.toString(),
            s.secondaryFilesVersion.toString(),
            s.secondaryFolderName,
            s.secondaryScanning.toString(),
            s.localOpActive.toString(),
            s.localOpMessage,
            (s.diffSummary != null).toString(),
            s.copyResult?.id ?: "",
            s.startupPermDialogNeeded.toString(),
            s.senderDuplicateGroups.size.toString(),
            s.receiverDuplicateGroups.size.toString(),
            s.logs.size.toString(),
            s.syncHistory.size.toString(),
            s.savedProfiles.size.toString(),
            s.coupledDevices.size.toString(),
            s.pairError ?: "",
            s.folderError ?: ""
        ).joinToString("|")
    }

    private fun scheduleStatePush(state: SyncUiState) {
        if (!pageReady) return
        val sig = buildUrgentSignature(state)
        val urgentChanged = sig != lastUrgentSignature
        val now = System.currentTimeMillis()
        val elapsed = now - lastPushAt

        if (urgentChanged || elapsed >= 200L) {
            scheduledPushJob?.cancel()
            scheduledPushJob = null
            lastUrgentSignature = sig
            pushSnapshotNow(state)
            return
        }

        if (scheduledPushJob?.isActive == true) return
        scheduledPushJob = lifecycleScope.launch {
            delay(200L - elapsed)
            if (pageReady) {
                val latest = engine.uiState.value
                lastUrgentSignature = buildUrgentSignature(latest)
                pushSnapshotNow(latest)
            }
        }
    }

    private fun pushSnapshotNow(state: SyncUiState) {
        if (!pageReady || isFinishing || isDestroyed || snapshotExecutor.isShutdown) return
        lastPushAt = System.currentTimeMillis()
        pendingSnapshotState.set(state)
        if (!snapshotPushInFlight.compareAndSet(false, true)) return
        try {
            snapshotExecutor.execute {
                try {
                    while (pageReady && !isFinishing && !isDestroyed) {
                        val nextState = pendingSnapshotState.getAndSet(null) ?: break
                        try {
                            val json = engine.toWebStateSnapshotJson(nextState)
                            latestSnapshotJson.set(json)
                            runOnUiThread {
                                if (pageReady && !isFinishing && !isDestroyed && ::webView.isInitialized) {
                                    webView.evaluateJavascript(
                                        "var s=window.SyncBridgeNative&&window.SyncBridgeNative.consumeLatestSnapshotJson&&window.SyncBridgeNative.consumeLatestSnapshotJson();if(s&&window.__onSyncBridgeNativeState){window.__onSyncBridgeNativeState(s);}",
                                        null
                                    )
                                }
                            }
                        } catch (_: Throwable) {
                        }
                    }
                } finally {
                    snapshotPushInFlight.set(false)
                    val trailing = pendingSnapshotState.getAndSet(null)
                    if (trailing != null && pageReady && !isFinishing && !isDestroyed && !snapshotExecutor.isShutdown) {
                        pushSnapshotNow(trailing)
                    }
                }
            }
        } catch (_: Throwable) {
            snapshotPushInFlight.set(false)
        }
    }

    @Suppress("DEPRECATION")
    override fun onTrimMemory(level: Int) {
        super.onTrimMemory(level)
        if (::engine.isInitialized && level >= ComponentCallbacks2.TRIM_MEMORY_RUNNING_LOW) {
            engine.trimMemoryCaches(aggressive = level >= ComponentCallbacks2.TRIM_MEMORY_RUNNING_CRITICAL)
        }
    }

    override fun onLowMemory() {
        super.onLowMemory()
        if (::engine.isInitialized) {
            engine.trimMemoryCaches(aggressive = true)
        }
    }

    override fun onResume() {
        super.onResume()
        if (::webView.isInitialized) webView.onResume()
        if (::engine.isInitialized) {
            engine.refreshBatteryStatus()
        }
    }

    override fun onPause() {
        if (::webView.isInitialized) webView.onPause()
        super.onPause()
    }

    override fun onDestroy() {
        pageReady = false
        scheduledPushJob?.cancel()
        snapshotExecutor.shutdownNow()
        if (::webView.isInitialized) {
            try {
                if (::rootContainer.isInitialized) {
                    rootContainer.removeView(webView)
                }
                webView.removeJavascriptInterface("SyncBridgeNative")
                webView.destroy()
            } catch (_: Throwable) {
            }
        }
        if (::engine.isInitialized) {
            engine.destroy()
        }
        super.onDestroy()
    }

    inner class SyncBridgeJsBridge {
        @JavascriptInterface
        fun getInitialSnapshotJson(): String = engine.toWebStateSnapshotJson()

        @JavascriptInterface
        fun consumeLatestSnapshotJson(): String = latestSnapshotJson.getAndSet("")

        @JavascriptInterface
        fun getLocalFilesSliceJson(offset: Int, limit: Int): String =
            engine.getLocalFilesSliceJson(offset, limit)

        @JavascriptInterface
        fun getRemoteFilesSliceJson(offset: Int, limit: Int): String =
            engine.getRemoteFilesSliceJson(offset, limit)

        @JavascriptInterface
        fun getSecondaryLocalFilesSliceJson(offset: Int, limit: Int): String =
            engine.getSecondaryLocalFilesSliceJson(offset, limit)

        @JavascriptInterface
        fun setDeviceName(name: String) {
            engine.setDeviceName(name)
        }

        @JavascriptInterface
        fun setRole(role: String) {
            engine.setRole(role)
        }

        @JavascriptInterface
        fun swapRoles() {
            engine.swapRoles()
        }

        @JavascriptInterface
        fun refreshDiscovery() {
            engine.refreshDiscovery()
        }

        @JavascriptInterface
        fun requestPair(targetPeerId: String) {
            engine.requestPair(targetPeerId)
        }

        @JavascriptInterface
        fun cancelPairRequest(requestId: String) {
            engine.cancelOutgoingPair(requestId)
        }

        @JavascriptInterface
        fun respondPairRequest(requestId: String, accept: Boolean) {
            engine.respondPairRequest(requestId, accept)
        }

        @JavascriptInterface
        fun leavePair() {
            engine.leavePair()
        }

        @JavascriptInterface
        fun removeCoupledDevice(selfName: String, partnerName: String) {
            engine.removeCoupledDevice(selfName, partnerName)
        }

        @JavascriptInterface
        fun pickFolder() {
            runOnUiThread {
                pendingFolderPickTarget = "left"
                launchFolderPickerSafe()
            }
        }

        @JavascriptInterface
        fun pickSecondaryFolder() {
            runOnUiThread {
                pendingFolderPickTarget = "right"
                launchFolderPickerSafe()
            }
        }

        @JavascriptInterface
        fun selectSecondaryProfile(profileId: String) {
            engine.selectSecondaryProfileById(profileId)
        }

        @JavascriptInterface
        fun rescanSecondaryFolder() {
            try {
                engine.rescanSecondaryFolder()
            } catch (_: Throwable) {
            }
        }

        @JavascriptInterface
        fun listZipEntriesJson(side: String, zipRelativePath: String): String =
            engine.listZipEntriesJson(side, zipRelativePath)

        @JavascriptInterface
        fun createLocalDirOnSideJson(side: String, parentPath: String, name: String): String =
            engine.createLocalDirOnSideJson(side, parentPath, name)

        @JavascriptInterface
        fun requestRemoteCreateDir(parentPath: String, name: String) {
            engine.requestRemoteCreateDir(parentPath, name)
        }

        @JavascriptInterface
        fun copyOrMoveLocalBetweenPanesJson(requestJson: String): String =
            engine.copyOrMoveLocalBetweenPanesJson(requestJson)

        @JavascriptInterface
        fun cancelLocalOp() {
            engine.cancelLocalOp()
        }

        @JavascriptInterface
        fun loadConfigFileJson(): String = engine.loadConfigFileJson()

        @JavascriptInterface
        fun saveConfigFileJson(json: String): Boolean = engine.saveConfigFileJson(json)

        @JavascriptInterface
        fun listLocalStorageRootsJson(): String = engine.listLocalStorageRootsJson()

        @JavascriptInterface
        fun listLocalStorageChildrenJson(rootId: String, relativePath: String): String =
            engine.listLocalStorageChildrenJson(rootId, relativePath)

        @JavascriptInterface
        fun createLocalStorageDirJson(rootId: String, parentPath: String, name: String): String =
            engine.createLocalStorageDirJson(rootId, parentPath, name)

        @JavascriptInterface
        fun requestRemoteStorageRoots(requestId: String) {
            engine.requestRemoteStorageRoots(requestId)
        }

        @JavascriptInterface
        fun requestRemoteStorageChildren(requestId: String, rootId: String, relativePath: String) {
            engine.requestRemoteStorageChildren(requestId, rootId, relativePath)
        }

        @JavascriptInterface
        fun requestRemoteCreateStorageDir(requestId: String, rootId: String, parentPath: String, name: String) {
            engine.requestRemoteCreateStorageDir(requestId, rootId, parentPath, name)
        }

        @JavascriptInterface
        fun openLocalStorageRootPath(rootId: String, relativePath: String): Boolean =
            engine.openLocalStorageRootPath(rootId, relativePath)

        @JavascriptInterface
        fun requestRemoteStorageSwitch(rootId: String, relativePath: String) {
            engine.requestRemoteStorageSwitch(rootId, relativePath)
        }

        @JavascriptInterface
        fun rescanActiveFolder() {
            try {
                engine.rescanActiveFolder()
            } catch (_: Throwable) {
            }
        }

        @JavascriptInterface
        fun restoreProfile(profileId: String) {
            engine.restoreProfileById(profileId)
        }

        @JavascriptInterface
        fun deleteProfile(profileId: String) {
            engine.deleteProfile(profileId)
        }

        @JavascriptInterface
        fun requestRemoteFolderSwitch(folderName: String) {
            engine.requestRemoteFolderSwitch(folderName)
        }

        @JavascriptInterface
        fun grantStartupAccess(withFolderPicker: Boolean) {
            engine.markStartupStorageGranted()
            runOnUiThread {
                if (withFolderPicker) {
                    launchFolderPickerSafe()
                } else if (!StorageSafEngine.hasAllFilesAccess(this@MainActivity)) {
                    try {
                        startActivity(engine.createAllFilesAccessIntent())
                    } catch (_: Throwable) {
                    }
                }
            }
        }

        @JavascriptInterface
        fun dismissStartupDialog() {
            engine.dismissStartupDialog()
        }

        @JavascriptInterface
        fun setSyncOptionsJson(optionsJson: String) {
            engine.updateOptionsFromJson(optionsJson)
        }

        @JavascriptInterface
        fun analyzeDiffJson(scopeJson: String) {
            engine.analyzeDiffJson(scopeJson)
        }

        @JavascriptInterface
        fun startSyncJson(scopeJson: String, isManual: Boolean) {
            engine.startSyncJson(scopeJson, isManual)
        }

        @JavascriptInterface
        fun cancelSync() {
            engine.cancelSync()
        }

        @JavascriptInterface
        fun refreshDualTrees() {
            engine.refreshDualTrees()
        }

        @JavascriptInterface
        fun dismissCopyResult() {
            engine.dismissCopyResult()
        }

        @JavascriptInterface
        fun clearHistory() {
            engine.clearHistory()
        }

        @JavascriptInterface
        fun clearLogs() {
            engine.clearLogs()
        }

        @JavascriptInterface
        fun deleteSourceFilesJson(pathsJson: String): String =
            engine.deleteSourceFilesJson(pathsJson)

        @JavascriptInterface
        fun deleteDestFilesJson(pathsJson: String): String =
            engine.deleteDestFilesJson(pathsJson)

        @JavascriptInterface
        fun startLocalDuplicateScanJson(policyJson: String, autoDelete: Boolean) {
            engine.startLocalDuplicateScanJson(policyJson, autoDelete)
        }

        @JavascriptInterface
        fun deleteLocalDuplicateFilesJson(pathsJson: String) {
            engine.deleteLocalDuplicateFilesJson(pathsJson)
        }

        @JavascriptInterface
        fun openOrDownloadDestFile(relativePath: String) {
            lifecycleScope.launch(Dispatchers.IO) {
                val (uri, mimeOrErr) = engine.exportAndOpenDestFile(relativePath)
                runOnUiThread {
                    if (uri != null) {
                        Toast.makeText(
                            this@MainActivity,
                            "Downloads/SyncBridge に保存しました",
                            Toast.LENGTH_SHORT
                        ).show()
                        try {
                            val viewIntent = Intent(Intent.ACTION_VIEW).apply {
                                setDataAndType(uri, mimeOrErr ?: "*/*")
                                addFlags(Intent.FLAG_GRANT_READ_URI_PERMISSION)
                            }
                            startActivity(Intent.createChooser(viewIntent, "ファイルを開く"))
                        } catch (_: Throwable) {
                        }
                    } else {
                        Toast.makeText(
                            this@MainActivity,
                            mimeOrErr ?: "ファイルを開けませんでした",
                            Toast.LENGTH_SHORT
                        ).show()
                    }
                }
            }
        }

        @JavascriptInterface
        fun dismissDuplicateDialog(side: String) {
            engine.dismissDuplicateDialog(side)
        }

        @JavascriptInterface
        fun saveLogsText(content: String, filename: String): Boolean {
            lifecycleScope.launch(Dispatchers.IO) {
                val (uri, err) = engine.exportLogsToDownloads(content, filename)
                runOnUiThread {
                    if (uri != null) {
                        Toast.makeText(
                            this@MainActivity,
                            "Downloads/SyncBridge にエラーログを保存しました",
                            Toast.LENGTH_SHORT
                        ).show()
                    } else {
                        Toast.makeText(
                            this@MainActivity,
                            err ?: "ログ保存に失敗しました",
                            Toast.LENGTH_SHORT
                        ).show()
                    }
                }
            }
            return true
        }

        @JavascriptInterface
        fun reportWebLog(level: String, category: String, message: String, detail: String?) {
            val lvl = when (level.lowercase()) {
                "error" -> LogLevel.ERROR
                "warn" -> LogLevel.WARN
                "success" -> LogLevel.SUCCESS
                else -> LogLevel.INFO
            }
            val cat = category.takeIf { it == "ws" || it == "p2p" || it == "scan" || it == "sync" || it == "worker" }
                ?: "worker"
            engine.appendLog(lvl, cat, message, detail?.takeIf { it.isNotEmpty() })
        }
    }
}
