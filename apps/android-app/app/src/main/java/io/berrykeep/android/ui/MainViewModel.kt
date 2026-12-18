package io.berrykeep.android.ui

import android.app.Application
import android.net.Uri
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.webkit.WebStorage
import android.os.SystemClock
import android.provider.DocumentsContract
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import androidx.lifecycle.ProcessLifecycleOwner
import androidx.lifecycle.viewModelScope
import io.berrykeep.android.BuildConfig
import io.berrykeep.android.api.StoreIndexEntry
import io.berrykeep.android.api.StoreIndexResponse
import io.berrykeep.android.api.StoreIndexSortOrder
import io.berrykeep.android.data.AppConnectionStatus
import io.berrykeep.android.data.ConnectionRouteSnapshot
import io.berrykeep.android.data.hasRecentSuccessfulActivity
import io.berrykeep.android.data.AndroidDiagnosticLog as Log
import io.berrykeep.android.data.writeAndroidDiagnosticLogExport
import io.berrykeep.android.data.DeviceAuthState
import io.berrykeep.android.data.EnrollmentAccessVerification
import io.berrykeep.android.data.EmbeddedWebUiSession
import io.berrykeep.android.data.EmbeddedWebUiSessionRegistry
import io.berrykeep.android.data.PrivateWebServiceBrowserSession
import io.berrykeep.android.data.DeviceIdentityStorageException
import io.berrykeep.android.data.FolderSyncConfig
import io.berrykeep.android.data.withRestoredFolderAccess
import io.berrykeep.android.data.FolderSyncNetworkPolicy
import io.berrykeep.android.data.GlobalFolderSyncStatus
import io.berrykeep.android.data.FolderSyncServiceStatus
import io.berrykeep.android.data.mergeGlobalFolderSyncStatus
import io.berrykeep.android.ui.screens.ThumbnailBitmapCache
import io.berrykeep.android.data.BerryKeepPreferences
import io.berrykeep.android.data.BerryKeepRepository
import io.berrykeep.android.data.RustPreferencesBridge
import io.berrykeep.android.data.TitleLatencyMonitorSettings
import io.berrykeep.android.data.TitleLatencyProbeStatus
import io.berrykeep.android.data.parseAllowedWifiSsidsInput
import io.berrykeep.android.ui.theme.normalizeBerryKeepAccentColorHex
import io.berrykeep.android.work.FolderSyncScheduler
import io.berrykeep.android.work.FolderSyncEligibilityGate
import io.berrykeep.android.work.FolderSyncProfileEligibility
import io.berrykeep.android.work.FolderSyncExecutionCoordinator
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import java.util.UUID

private const val GALLERY_PAGE_SIZE = 32
private const val GALLERY_PAGE_PRELOAD_RADIUS = 1
private const val GALLERY_PAGE_KEEP_RADIUS = 2
private const val GALLERY_FLATTENED_DEPTH = 64
private const val FOLDER_SYNC_HISTORY_PAGE_SIZE = 20
private const val FOLDER_SYNC_HISTORY_REFRESH_MS = 5_000L
private const val CONNECTION_ROUTE_SNAPSHOT_POLL_MS = 1_000L
private const val TITLE_LATENCY_STATUS_POLL_MS = 1_000L
private const val TASK_QUEUE_STATUS_POLL_MS = 30_000L
internal const val TITLE_LATENCY_BACKGROUND_GRACE_PERIOD_MILLIS = 5_000L
private const val ENROLLMENT_VERIFICATION_POLL_MS = 5_000L
private const val ENROLLMENT_LOG_TAG = "EnrollmentDiagnostics"

private data class TimingDiagnosticsCredentials(
    val connectionInput: String,
    val serverCaPem: String?,
    val clientIdentityJson: String,
)

private data class PersistedMainUiState(
    val syncProfiles: List<FolderSyncConfig>,
    val deviceAuthResult: Result<DeviceAuthState>,
    val appConnectionStatus: AppConnectionStatus,
    val galleryViewMode: GalleryViewMode,
    val titleLatencyMonitorSettings: TitleLatencyMonitorSettings,
    val themeAccentColorHex: String,
)

class MainViewModel(
    application: Application,
) : AndroidViewModel(application) {
    private companion object {
        const val WEB_UI_BACKGROUND_GRACE_PERIOD_MILLIS = 10_000L
    }

    private val repository = BerryKeepRepository()
    private var galleryRequestVersion = 0
    private var remotePrefixPickerRequestVersion = 0
    private var pinnedGalleryItemIndex: Int? = null
    private var folderSyncStatusMonitorJob: Job? = null
    private var appConnectionStatusMonitorJob: Job? = null
    private var connectionRoutesMonitorJob: Job? = null
    private var titleLatencyConfigurationJob: Job? = null
    private var titleLatencyStatusMonitorJob: Job? = null
    private var taskQueueStatusMonitorJob: Job? = null
    private var titleLatencyBackgroundStopJob: Job? = null
    private var webUiBackgroundStopJob: Job? = null
    private var enrollmentVerificationMonitorJob: Job? = null
    private val uiObservationGate = UiObservationGate()
    private val mainHandler = Handler(Looper.getMainLooper())
    private val preferenceWriteMutex = Mutex()
    private val titleLatencyNativeControlMutex = ProcessTitleLatencyNativeControl.mutex
    private val titleLatencyNativeControlGate = ProcessTitleLatencyNativeControl.gate
    private val webUiNativeLifecycle = ProcessWebUiNativeLifecycle.coordinator
    private val webUiStartLoadingOwnership = WebUiStartLoadingOwnership()
    private val clearedWebUiCleanupScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    @Volatile
    private var deviceAuthState = DeviceAuthState()

    var uiState = androidx.compose.runtime.mutableStateOf(MainUiState())
        private set

    private val delayedActionScheduler = HandlerDelayedActionScheduler(mainHandler)
    private val webUiSessionBackgroundGrace = BackgroundGraceAction(
        scheduler = delayedActionScheduler,
        gracePeriodMillis = WEB_UI_BACKGROUND_GRACE_PERIOD_MILLIS,
        onGraceExpired = ::stopWebUiAfterBackgroundGrace,
    )
    private val titleLatencyBackgroundGrace = BackgroundGraceAction(
        scheduler = delayedActionScheduler,
        gracePeriodMillis = TITLE_LATENCY_BACKGROUND_GRACE_PERIOD_MILLIS,
        onGraceExpired = ::stopTitleLatencyAfterBackgroundGrace,
    )

    @Volatile
    private var processLifecycleObserverActive = true
    private var processLifecycleObserverRegistered = false
    private val processLifecycleObserver = LifecycleEventObserver { _, event ->
        when (event) {
            Lifecycle.Event.ON_START -> handleProcessStarted()
            Lifecycle.Event.ON_STOP -> handleProcessStopped()

            else -> Unit
        }
    }

    init {
        PrivateWebServiceBrowserSession.registerBackgroundSessionEndedCallback {
            runOnMainThread {
                if (uiState.value.webUiSession != null && !uiObservationGate.observationJobsActive) {
                    webUiSessionBackgroundGrace.schedule()
                }
            }
        }
        registerProcessLifecycleObserver()
        loadPersistedState()
    }

    override fun onCleared() {
        processLifecycleObserverActive = false
        unregisterProcessLifecycleObserver()
        PrivateWebServiceBrowserSession.clearBackgroundSessionEndedCallback()
        webUiSessionBackgroundGrace.cancel()
        val cleanupGeneration = webUiNativeLifecycle.nextGeneration()
        webUiBackgroundStopJob?.cancel()
        webUiBackgroundStopJob = null
        titleLatencyBackgroundGrace.cancel()
        val titleLatencyCleanupGeneration = titleLatencyNativeControlGate.next()
        titleLatencyBackgroundStopJob?.cancel()
        titleLatencyBackgroundStopJob = null
        EmbeddedWebUiSessionRegistry.clear()
        stopUiObservation()
        stopEnrollmentVerificationMonitor()
        titleLatencyConfigurationJob?.cancel()
        titleLatencyConfigurationJob = null
        Thread(
            {
                runCatching {
                    runBlocking {
                        titleLatencyNativeControlMutex.withLock {
                            if (titleLatencyNativeControlGate.isCurrent(titleLatencyCleanupGeneration)) {
                                repository.stopTitleLatencyMonitor()
                            }
                        }
                    }
                }.onFailure { error ->
                    Log.w("MainViewModel", "Failed to stop cleared title latency monitor", error)
                }
            },
            "berrykeep-title-latency-stop",
        ).start()
        stopWebUiAfterCleared(cleanupGeneration)
        super.onCleared()
    }

    private fun registerProcessLifecycleObserver() {
        runOnMainThread {
            if (processLifecycleObserverActive && !processLifecycleObserverRegistered) {
                ProcessLifecycleOwner.get().lifecycle.addObserver(processLifecycleObserver)
                processLifecycleObserverRegistered = true
            }
        }
    }

    private fun unregisterProcessLifecycleObserver() {
        runOnMainThread {
            if (processLifecycleObserverRegistered) {
                ProcessLifecycleOwner.get().lifecycle.removeObserver(processLifecycleObserver)
                processLifecycleObserverRegistered = false
            }
        }
    }

    private fun runOnMainThread(action: () -> Unit) {
        if (Looper.myLooper() == Looper.getMainLooper()) {
            action()
        } else {
            mainHandler.post(action)
        }
    }

    private fun handleProcessStarted() {
        PrivateWebServiceBrowserSession.appForegrounded(getApplication())
        webUiSessionBackgroundGrace.cancel()
        titleLatencyBackgroundGrace.cancel()
        titleLatencyNativeControlGate.next()
        titleLatencyBackgroundStopJob?.cancel()
        titleLatencyBackgroundStopJob = null
        if (uiObservationGate.enterForeground() == UiObservationTransition.START) {
            startUiObservationJobs()
        }
    }

    private fun handleProcessStopped() {
        PrivateWebServiceBrowserSession.appBackgrounded()
        if (uiObservationGate.leaveForeground() == UiObservationTransition.STOP) {
            stopUiObservationJobs()
        }
        viewModelScope.launch(Dispatchers.IO) {
            runAppConnectionStatusFlush(
                flush = RustPreferencesBridge::flushAppConnectionStatus,
                onFailure = { error ->
                    Log.w("MainViewModel", "Connection status background flush failed", error)
                },
            )
        }
        if (uiState.value.webUiSession != null && !PrivateWebServiceBrowserSession.isActive()) {
            webUiSessionBackgroundGrace.schedule()
        }
        if (uiState.value.titleLatencyMonitorSettings.enabled) {
            titleLatencyBackgroundGrace.schedule()
        }
    }

    private fun stopTitleLatencyAfterBackgroundGrace() {
        if (
            uiObservationGate.observationJobsActive ||
            !uiState.value.titleLatencyMonitorSettings.enabled
        ) {
            return
        }
        titleLatencyBackgroundStopJob?.cancel()
        val operationGeneration = titleLatencyNativeControlGate.next()
        titleLatencyBackgroundStopJob = viewModelScope.launch {
            try {
                withContext(Dispatchers.IO) {
                    titleLatencyNativeControlMutex.withLock {
                        if (titleLatencyNativeControlGate.isCurrent(operationGeneration)) {
                            repository.stopTitleLatencyMonitor()
                        }
                    }
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                Log.w("MainViewModel", "Failed to stop background title latency monitor", error)
            }
        }
    }

    private fun startUiObservationJobs() {
        notifyManagedClientForegrounded()
        startAppConnectionStatusMonitor()
        startFolderSyncStatusMonitor()
        if (uiState.value.selectedSection == MainSection.HOME) {
            startTaskQueueStatusMonitor()
        }
        if (uiState.value.titleLatencyMonitorSettings.enabled) {
            configureTitleLatencyMonitor()
        }
        if (uiState.value.selectedSection.isConnectionDiagnosticsSection()) {
            startConnectionRoutesMonitor()
        }
    }

    private fun loadPersistedState() {
        viewModelScope.launch {
            val persistedResult = withContext(Dispatchers.IO) {
                runCatching {
                    PersistedMainUiState(
                        syncProfiles = BerryKeepPreferences.getFolderSyncConfigs(getApplication()),
                        deviceAuthResult = runCatching {
                            BerryKeepPreferences.getDeviceAuthState(getApplication())
                        },
                        appConnectionStatus = RustPreferencesBridge.appConnectionStatus()
                            .filterNotNull()
                            .first(),
                        galleryViewMode = BerryKeepPreferences.getGalleryViewMode(getApplication()),
                        titleLatencyMonitorSettings =
                            BerryKeepPreferences.getTitleLatencyMonitorSettings(getApplication()),
                        themeAccentColorHex = BerryKeepPreferences.getThemeAccentColor(getApplication()),
                    )
                }
            }
            val persisted = persistedResult.getOrElse { error ->
                uiState.value = uiState.value.copy(
                    persistedStateLoaded = true,
                    status = "App preferences unavailable: ${error.message}",
                )
                markPersistedStateLoaded()
                return@launch
            }
            val deviceAuth = persisted.deviceAuthResult.getOrDefault(DeviceAuthState())
            deviceAuthState = deviceAuth
            val loadedState = uiState.value.copy(
                persistedStateLoaded = true,
                syncProfiles = persisted.syncProfiles,
                deviceIdentity = deviceAuth.toDeviceIdentityUiState(),
                nodePriorityOverrides = deviceAuth.nodePriorityOverrides(),
                deviceLabelInput = deviceAuth.label.orEmpty(),
                appConnectionStatus = persisted.appConnectionStatus,
                galleryMode = persisted.galleryViewMode,
                titleLatencyMonitorSettings = persisted.titleLatencyMonitorSettings,
                themeAccentColorHex = persisted.themeAccentColorHex,
                status = persisted.deviceAuthResult.exceptionOrNull()?.let { error ->
                    "Device identity unavailable: ${error.message}"
                } ?: uiState.value.status,
            )
            val initialState = withContext(Dispatchers.IO) {
                loadedState.copy(
                    globalFolderSyncStatus = buildGlobalFolderSyncStatus(
                        state = loadedState,
                        runtimeStatus = loadedState.folderSyncStatus,
                        previousStatus = null,
                    ),
                )
            }
            uiState.value = initialState
            persistPreference {
                FolderSyncScheduler.reschedule(getApplication())
            }
            markPersistedStateLoaded()
        }
    }

    private fun markPersistedStateLoaded() {
        if (
            uiObservationGate.markPersistedStateLoaded() ==
            UiObservationTransition.START
        ) {
            startUiObservationJobs()
        }
    }

    private fun persistPreference(write: () -> Unit) {
        viewModelScope.launch {
            preferenceWriteMutex.withLock {
                runCatching {
                    withContext(Dispatchers.IO) {
                        write()
                    }
                }.onFailure { error ->
                    Log.e("MainViewModel", "Failed to persist app preference", error)
                }
            }
        }
    }

    private fun persistFolderSyncProfiles(profiles: List<FolderSyncConfig>) {
        persistPreference {
            BerryKeepPreferences.setFolderSyncConfigs(getApplication(), profiles)
            FolderSyncScheduler.reschedule(getApplication(), resetOutageBackoff = true)
        }
    }

    private fun stopUiObservation() {
        uiObservationGate.leaveForeground()
        stopUiObservationJobs()
    }

    private fun stopUiObservationJobs() {
        titleLatencyConfigurationJob?.cancel()
        titleLatencyConfigurationJob = null
        stopAppConnectionStatusMonitor()
        stopFolderSyncStatusMonitor()
        stopTaskQueueStatusMonitor()
        stopTitleLatencyStatusMonitor()
        stopConnectionRoutesMonitor()
    }

    private fun notifyManagedClientForegrounded() {
        viewModelScope.launch {
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    Log.w("MainViewModel", "Foreground identity refresh failed", error)
                    return@launch
                }
            val connectionInput = deviceAuth.connectionBootstrapJson()
            val clientIdentityJson = deviceAuth.toClientIdentityJson()
            if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
                return@launch
            }
            withContext(Dispatchers.IO) {
                runCatching {
                    repository.notifyForegrounded(
                        connectionInput = connectionInput,
                        serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                        clientIdentityJson = clientIdentityJson,
                    )
                }.onFailure { error ->
                    Log.w("MainViewModel", "Foreground route refresh hint failed", error)
                }
            }
        }
    }

    fun updateKey(value: String) {
        uiState.value = uiState.value.copy(key = value)
    }

    fun updateBootstrapInput(value: String) {
        uiState.value = uiState.value.copy(bootstrapInput = value)
    }

    fun updateDeviceLabelInput(value: String) {
        uiState.value = uiState.value.copy(deviceLabelInput = value)
    }

    fun updatePayload(value: String) {
        uiState.value = uiState.value.copy(payload = value)
    }

    fun updateThemeAccentColor(value: String) {
        val normalized = normalizeBerryKeepAccentColorHex(value) ?: return
        uiState.value = uiState.value.copy(themeAccentColorHex = normalized)
        persistPreference {
            BerryKeepPreferences.setThemeAccentColor(getApplication(), normalized)
        }
    }

    fun updateTitleLatencyMonitorEnabled(enabled: Boolean) {
        updateTitleLatencyMonitorSettings(
            uiState.value.titleLatencyMonitorSettings.copy(enabled = enabled),
        )
    }

    fun updateTitleLatencyMonitorPeriodSeconds(periodSeconds: Long) {
        updateTitleLatencyMonitorSettings(
            uiState.value.titleLatencyMonitorSettings.copy(periodSeconds = periodSeconds),
        )
    }

    fun updateNodeConnectionPriorityOverride(nodeId: String, priority: Int?) {
        val current = deviceAuthState
        runCatching { current.withNodePriorityOverride(nodeId, priority) }
            .onSuccess { updated ->
                BerryKeepPreferences.setDeviceAuthState(getApplication(), updated)
                deviceAuthState = updated
                uiState.value = uiState.value.copy(
                    nodePriorityOverrides = updated.nodePriorityOverrides(),
                    status = if (priority == null) {
                        "Using the server priority for node $nodeId"
                    } else {
                        "Set node $nodeId priority override to $priority"
                    },
                )
                refreshConnectionRoutes()
            }
            .onFailure { error ->
                setStatus("Could not update server node priority: ${error.message}")
            }
    }

    private fun updateTitleLatencyMonitorSettings(settings: TitleLatencyMonitorSettings) {
        val normalized = settings.normalized()
        uiState.value = uiState.value.copy(titleLatencyMonitorSettings = normalized)
        persistPreference {
            BerryKeepPreferences.setTitleLatencyMonitorSettings(getApplication(), normalized)
        }
        titleLatencyBackgroundGrace.cancel()
        titleLatencyBackgroundStopJob?.cancel()
        titleLatencyBackgroundStopJob = null
        configureTitleLatencyMonitor()
    }

    fun putObject() {
        val key = uiState.value.key
        val payload = uiState.value.payload
        execute(
            loadingMessage = "Uploading object...",
            action = { deviceAuth ->
                repository.putObject(
                    deviceAuth.connectionBootstrapJson(),
                    key,
                    payload,
                    deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                    deviceAuth.toClientIdentityJson(),
                )
            },
            successMessage = { statusCode -> "PUT ok: HTTP $statusCode" },
        )
    }

    fun getObject() {
        val key = uiState.value.key
        execute(
            loadingMessage = "Downloading object...",
            action = { deviceAuth ->
                repository.getObject(
                    deviceAuth.connectionBootstrapJson(),
                    key,
                    serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                    clientIdentityJson = deviceAuth.toClientIdentityJson(),
                )
            },
            successMessage = { body -> "GET ok: ${body.length} bytes" },
            onSuccess = { body ->
                uiState.value = uiState.value.copy(objectBody = body)
            },
        )
    }

    fun clearCachedData() {
        webUiSessionBackgroundGrace.cancel()
        uiState.value = uiState.value.copy(status = "Clearing cached data…")
        viewModelScope.launch {
            val result = runCatching {
                withContext(Dispatchers.Main) {
                    WebStorage.getInstance().deleteAllData()
                }
                withContext(Dispatchers.IO) {
                    repository.clearCachedData()
                }
            }
            result.onSuccess {
                ThumbnailBitmapCache.clear()
                EmbeddedWebUiSessionRegistry.clear()
                uiState.value = uiState.value.copy(
                    webUiSession = null,
                    status = "Cached data cleared. Reopen the Web UI to fetch fresh map data.",
                )
            }.onFailure { error ->
                uiState.value = uiState.value.copy(
                    status = "Failed to clear cached data: ${error.message}",
                )
            }
        }
    }

    fun setStatus(message: String) {
        Log.i("MainViewModel", "status: $message")
        uiState.value = uiState.value.copy(status = message)
    }

    fun exportDiagnosticLog(destination: Uri) {
        Log.i("DiagnosticExport", "Preparing diagnostic log export")
        val snapshot = uiState.value
        viewModelScope.launch {
            runCatching {
                withContext(Dispatchers.IO) {
                    // RustClientBridge currently exposes this count-bounded native log only as one
                    // JNI String. Keep it as the sole large intermediate until that API can stream.
                    val rustLog = runCatching { repository.getDiagnosticLog() }
                        .getOrElse { error ->
                            "Rust diagnostic log unavailable: ${error.message}\n"
                        }
                    val resolver = getApplication<Application>().contentResolver
                    val output = resolver.openOutputStream(destination, "wt")
                        ?: error("The selected destination could not be opened")
                    output.bufferedWriter(Charsets.UTF_8).use { writer ->
                        writeAndroidDiagnosticLogExport(
                            writer = writer,
                            generatedAtUnixMs = System.currentTimeMillis(),
                            metadata = diagnosticMetadata(snapshot),
                            applicationLogWriter = Log::writeTo,
                            rustLog = rustLog,
                        )
                    }
                }
            }.onSuccess {
                setStatus("Diagnostic log saved")
            }.onFailure { error ->
                Log.e("DiagnosticExport", "Failed to save diagnostic log", error)
                setStatus("Failed to save diagnostic log: ${error.message}")
            }
        }
    }

    private fun diagnosticMetadata(state: MainUiState): List<Pair<String, String>> {
        val deviceIdentity = state.deviceIdentity
        val activeRoutes = state.connectionRoutes?.let { routes ->
            routes.endpoints
                .filter { endpoint ->
                    endpoint.hasRecentSuccessfulActivity(routes.generatedAtUnixMs)
                }
                .sortedByDescending { endpoint -> endpoint.lastSuccessfulUseUnixMs }
        }.orEmpty()
        return listOf(
            "App version" to BuildConfig.LONG_VERSION,
            "Platform" to "Android ${Build.VERSION.RELEASE} (API ${Build.VERSION.SDK_INT})",
            "Device" to "${Build.MANUFACTURER} ${Build.MODEL}",
            "Cluster ID" to deviceIdentity.clusterId.ifBlank { "unavailable" },
            "Device ID" to deviceIdentity.deviceId.ifBlank { "unavailable" },
            "Device label" to deviceIdentity.label.orEmpty().ifBlank { "unavailable" },
            "Visible section" to state.selectedSection.name,
            "UI status" to state.status,
            "Connection state" to "${state.appConnectionStatus.state}: ${state.appConnectionStatus.message}",
            "Active routes" to activeRoutes
                .joinToString(separator = "; ") { route -> "${route.pathKind}: ${route.locator}" }
                .ifBlank { "none" },
            "Connection diagnostics error" to state.connectionRoutesError.orEmpty().ifBlank { "none" },
            "Title latency" to state.titleLatencyStatus.toString(),
            "Sync profile count" to state.syncProfiles.size.toString(),
        )
    }

    fun updateNewSyncLabel(value: String) {
        uiState.value = uiState.value.copy(newSyncLabel = value)
    }

    fun updateNewSyncPrefix(value: String) {
        uiState.value = uiState.value.copy(newSyncPrefix = value)
    }

    fun openRemotePrefixPicker() {
        loadRemotePrefixFolders(uiState.value.newSyncPrefix)
    }

    fun browseRemotePrefixPicker(path: String) {
        loadRemotePrefixFolders(path)
    }

    private fun loadRemotePrefixFolders(path: String) {
        val normalizedPath = normalizedRemotePrefixPath(path)
        val requestVersion = nextRemotePrefixPickerRequestVersion()
        val currentPicker = uiState.value.remotePrefixPicker
        uiState.value = uiState.value.copy(
            remotePrefixPicker = RemotePrefixPickerState(
                currentPath = normalizedPath,
                folders = if (currentPicker.currentPath == normalizedPath) currentPicker.folders else emptyList(),
                loading = true,
            ),
        )

        viewModelScope.launch {
            runCatching {
                val deviceAuth = refreshPersistedDeviceAuthState()
                val connectionInput = deviceAuth.connectionBootstrapJson()
                val clientIdentityJson = deviceAuth.toClientIdentityJson()
                check(connectionInput.isNotBlank() && !clientIdentityJson.isNullOrBlank()) {
                    "Enroll this device before browsing remote folders"
                }
                withContext(Dispatchers.IO) {
                    repository.storeIndexDirectoryListing(
                        connectionInput = connectionInput,
                        prefix = normalizedPath.ifBlank { null },
                        serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                        clientIdentityJson = clientIdentityJson,
                    )
                }
            }
                .onSuccess { listing ->
                    if (!isCurrentRemotePrefixPickerRequest(requestVersion)) {
                        return@onSuccess
                    }
                    uiState.value = uiState.value.copy(
                        remotePrefixPicker = RemotePrefixPickerState(
                            currentPath = normalizedPath,
                            folders = remotePrefixFolders(listing.entries),
                        ),
                    )
                }
                .onFailure { error ->
                    if (!isCurrentRemotePrefixPickerRequest(requestVersion)) {
                        return@onFailure
                    }
                    uiState.value = uiState.value.copy(
                        remotePrefixPicker = RemotePrefixPickerState(
                            currentPath = normalizedPath,
                            error = error.message ?: "Failed to load remote folders",
                        ),
                    )
                }
        }
    }

    fun updateNewSyncLocalFolder(value: String) {
        uiState.value = uiState.value.copy(
            newSyncLocalFolder = value,
            newSyncLocalFolderTreeUri = null,
        )
    }

    fun updateNewSyncLocalFolderSelection(
        localFolder: String,
        treeUri: String?,
    ) {
        uiState.value = uiState.value.copy(
            newSyncLocalFolder = localFolder,
            newSyncLocalFolderTreeUri = treeUri,
        )
    }

    fun updateNewSyncAllowWifi(value: Boolean) {
        uiState.value = uiState.value.copy(newSyncAllowWifi = value)
    }

    fun updateNewSyncAllowCellular(value: Boolean) {
        uiState.value = uiState.value.copy(newSyncAllowCellular = value)
    }

    fun updateNewSyncAllowOtherConnections(value: Boolean) {
        uiState.value = uiState.value.copy(newSyncAllowOtherConnections = value)
    }

    fun updateNewSyncAllowRoaming(value: Boolean) {
        uiState.value = uiState.value.copy(newSyncAllowRoaming = value)
    }

    fun updateNewSyncAllowedWifiSsids(value: String) {
        uiState.value = uiState.value.copy(newSyncAllowedWifiSsids = value)
    }

    fun selectSection(section: MainSection) {
        uiState.value = uiState.value.copy(selectedSection = section)
        if (section == MainSection.HOME) {
            startTaskQueueStatusMonitor()
        } else {
            stopTaskQueueStatusMonitor()
        }
        if (section.isConnectionDiagnosticsSection()) {
            startConnectionRoutesMonitor()
        } else {
            stopConnectionRoutesMonitor()
        }
        if (section == MainSection.SYNC) {
            refreshExpandedFolderSyncHistory(force = true)
        }
        if (
            section == MainSection.LIBRARY &&
            uiState.value.galleryCollection == null &&
            uiState.value.galleryDirectories.isEmpty() &&
            !uiState.value.galleryLoading
        ) {
            refreshGallery()
        }
        if (section == MainSection.GALLERY_MAP && uiState.value.webUiSession == null && !uiState.value.loading) {
            startWebUi()
        }
    }

    fun refreshConnectionRoutes() {
        stopConnectionRoutesMonitor()
        viewModelScope.launch {
            loadConnectionRoutes(
                refresh = true,
                showLoading = true,
                statusOnFailure = true,
            )
            if (uiState.value.selectedSection.isConnectionDiagnosticsSection()) {
                startConnectionRoutesMonitor()
            }
        }
    }

    fun resetTimingMeasurement() {
        runTimingDiagnosticsOperation(
            actionDescription = "reset timing measurements",
            markInProgress = { current ->
                current.copy(
                    timingMeasurementResetting = true,
                    connectionRoutesError = null,
                )
            },
            request = { credentials ->
                repository.resetConnectionTimingMeasurement(
                    connectionInput = credentials.connectionInput,
                    serverCaPem = credentials.serverCaPem,
                    clientIdentityJson = credentials.clientIdentityJson,
                )
            },
            onSuccess = { current, snapshot ->
                current.copy(
                    connectionRoutes = snapshot,
                    connectionRoutesError = null,
                    connectionRoutesLastLoadedUnixMs = System.currentTimeMillis(),
                    timingMeasurementStartedUnixMs = System.currentTimeMillis(),
                    status = "Timing measurement reset. Run an action to capture new requests.",
                )
            },
        )
    }

    fun runTimingStoreIndexTest() {
        runTimingDiagnosticsOperation(
            actionDescription = "run the store-index timing test",
            markInProgress = { current ->
                current.copy(
                    timingStoreIndexTestRunning = true,
                    connectionRoutesError = null,
                )
            },
            request = { credentials ->
                repository.runConnectionTimingStoreIndexTest(
                    connectionInput = credentials.connectionInput,
                    serverCaPem = credentials.serverCaPem,
                    clientIdentityJson = credentials.clientIdentityJson,
                )
            },
            onSuccess = { current, snapshot ->
                current.copy(
                    connectionRoutes = snapshot,
                    connectionRoutesError = null,
                    connectionRoutesLastLoadedUnixMs = System.currentTimeMillis(),
                    status = "Store-index timing test completed.",
                )
            },
        )
    }

    fun refreshGallery() {
        ThumbnailBitmapCache.clear()
        val request = currentGalleryRequest(pageSize = uiState.value.galleryCollection?.pageSize ?: GALLERY_PAGE_SIZE)
        val requestVersion = nextGalleryRequestVersion()
        pinnedGalleryItemIndex = null
        uiState.value = uiState.value.withGalleryRefreshStarted()
        viewModelScope.launch {
            runCatching {
                val deviceAuth = refreshPersistedDeviceAuthState()
                withContext(Dispatchers.IO) {
                    loadGalleryState(request, deviceAuth)
                }
            }
                .onSuccess { snapshot ->
                    if (!isCurrentGalleryRequest(requestVersion)) {
                        return@onSuccess
                    }
                    val firstPage = snapshot.firstPageItems
                    uiState.value = uiState.value.copy(
                        galleryCollection = snapshot.collection,
                        galleryPages = if (firstPage.isEmpty()) {
                            emptyMap()
                        } else {
                            mapOf(
                                0 to GalleryPageState(
                                    status = GalleryPageStatus.READY,
                                    items = firstPage,
                                ),
                            )
                        },
                        galleryDirectories = snapshot.directories,
                        galleryBreadcrumbs = snapshot.breadcrumbs,
                        galleryCurrentDirectoryDocumentId = snapshot.currentDirectoryDocumentId,
                        galleryCurrentDirectoryPath = snapshot.currentDirectoryPath,
                        galleryLoading = false,
                        galleryError = null,
                        status = when (snapshot.mode) {
                            GalleryViewMode.FLATTENED_ALL_IMAGES ->
                                "Gallery loaded: ${snapshot.collection.totalItemCount} images"
                            GalleryViewMode.CURRENT_DIRECTORY ->
                                "Gallery loaded: ${snapshot.collection.totalItemCount} images, ${snapshot.directories.size} folders in ${snapshot.currentDirectoryPath}"
                        },
                    )
                    updateVisibleGalleryPages(setOf(0))
                }
                .onFailure { error ->
                    if (!isCurrentGalleryRequest(requestVersion)) {
                        return@onFailure
                    }
                    uiState.value = uiState.value.withGalleryRefreshFailure(error)
                }
        }
    }

    fun updateGallerySort(sort: GallerySortOption) {
        if (uiState.value.gallerySort == sort) {
            return
        }
        uiState.value = uiState.value.copy(
            gallerySort = sort,
            galleryCollection = null,
            galleryPages = emptyMap(),
        )
        refreshGallery()
    }

    fun updateGalleryCaptureDateRange(captureDateRange: GalleryCaptureDateRange) {
        if (uiState.value.galleryCaptureDateRange == captureDateRange) {
            return
        }
        uiState.value = uiState.value.copy(
            galleryCaptureDateRange = captureDateRange,
            galleryCollection = null,
            galleryPages = emptyMap(),
        )
        refreshGallery()
    }

    fun updateGalleryShowSensitiveContent(showSensitiveContent: Boolean) {
        if (uiState.value.galleryShowSensitiveContent == showSensitiveContent) {
            return
        }
        uiState.value = uiState.value.copy(
            galleryShowSensitiveContent = showSensitiveContent,
            galleryCollection = null,
            galleryPages = emptyMap(),
        )
        refreshGallery()
    }

    fun toggleGalleryMediaLabel(item: GalleryImageItem, label: String) {
        if (!item.labelsResolved) {
            uiState.value = uiState.value.copy(
                status = "Image labels are temporarily unavailable. Refresh before editing them.",
            )
            return
        }
        val nextLabels = if (item.labels.contains(label)) {
            item.labels.filterNot { it == label }
        } else {
            item.labels + label
        }
        viewModelScope.launch {
            runCatching {
                val deviceAuth = refreshPersistedDeviceAuthState()
                withContext(Dispatchers.IO) {
                    repository.setMediaLabels(
                        connectionInput = deviceAuth.connectionBootstrapJson(),
                        key = item.remotePath,
                        labels = nextLabels,
                        serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                        clientIdentityJson = deviceAuth.toClientIdentityJson(),
                    )
                }
            }.onSuccess {
                refreshGallery()
            }.onFailure { error ->
                uiState.value = uiState.value.copy(
                    status = "Failed to update labels: ${error.message}",
                )
            }
        }
    }

    fun updateGalleryViewMode(mode: GalleryViewMode) {
        if (uiState.value.galleryMode == mode) {
            return
        }
        uiState.value = uiState.value.copy(
            galleryMode = mode,
            galleryCollection = null,
            galleryPages = emptyMap(),
            galleryDirectories = emptyList(),
            galleryBreadcrumbs = emptyList(),
            galleryCurrentDirectoryDocumentId = GALLERY_ROOT_DOCUMENT_ID,
            galleryCurrentDirectoryPath = GALLERY_ROOT_PATH,
        )
        persistPreference {
            BerryKeepPreferences.setGalleryViewMode(getApplication(), mode)
        }
        refreshGallery()
    }

    fun openGalleryDirectory(directory: GalleryDirectoryItem) {
        val nextBreadcrumbs = if (uiState.value.galleryMode == GalleryViewMode.CURRENT_DIRECTORY) {
            uiState.value.galleryBreadcrumbs + GalleryBreadcrumbItem(
                documentId = directory.documentId,
                label = directory.displayName,
                pathLabel = directory.pathLabel,
            )
        } else {
            emptyList()
        }
        uiState.value = uiState.value.copy(
            galleryCollection = null,
            galleryPages = emptyMap(),
            galleryBreadcrumbs = nextBreadcrumbs,
            galleryCurrentDirectoryDocumentId = directory.documentId,
            galleryCurrentDirectoryPath = directory.pathLabel,
        )
        refreshGallery()
    }

    fun navigateGalleryToRoot() {
        if (
            uiState.value.galleryCurrentDirectoryDocumentId == GALLERY_ROOT_DOCUMENT_ID &&
            uiState.value.galleryCurrentDirectoryPath == GALLERY_ROOT_PATH
        ) {
            return
        }
        uiState.value = uiState.value.copy(
            galleryCollection = null,
            galleryPages = emptyMap(),
            galleryBreadcrumbs = emptyList(),
            galleryCurrentDirectoryDocumentId = GALLERY_ROOT_DOCUMENT_ID,
            galleryCurrentDirectoryPath = GALLERY_ROOT_PATH,
        )
        refreshGallery()
    }

    fun navigateGalleryUp() {
        if (uiState.value.galleryBreadcrumbs.isEmpty()) {
            navigateGalleryToRoot()
            return
        }
        val nextBreadcrumbs = uiState.value.galleryBreadcrumbs.dropLast(1)
        val nextCurrent = nextBreadcrumbs.lastOrNull()
        uiState.value = uiState.value.copy(
            galleryCollection = null,
            galleryPages = emptyMap(),
            galleryBreadcrumbs = nextBreadcrumbs,
            galleryCurrentDirectoryDocumentId = nextCurrent?.documentId ?: GALLERY_ROOT_DOCUMENT_ID,
            galleryCurrentDirectoryPath = nextCurrent?.pathLabel ?: GALLERY_ROOT_PATH,
        )
        refreshGallery()
    }

    fun navigateGalleryToBreadcrumb(index: Int) {
        if (index < 0) {
            navigateGalleryToRoot()
            return
        }
        val nextBreadcrumbs = uiState.value.galleryBreadcrumbs.take(index + 1)
        val nextCurrent = nextBreadcrumbs.lastOrNull()
        uiState.value = uiState.value.copy(
            galleryCollection = null,
            galleryPages = emptyMap(),
            galleryBreadcrumbs = nextBreadcrumbs,
            galleryCurrentDirectoryDocumentId = nextCurrent?.documentId ?: GALLERY_ROOT_DOCUMENT_ID,
            galleryCurrentDirectoryPath = nextCurrent?.pathLabel ?: GALLERY_ROOT_PATH,
        )
        refreshGallery()
    }

    fun galleryItemAt(index: Int): GalleryImageItem? {
        val collection = uiState.value.galleryCollection ?: return null
        if (index < 0 || index >= collection.totalItemCount) {
            return null
        }
        val page = uiState.value.galleryPages[pageIndexForGalleryEntry(index, collection.pageSize)]
            ?: return null
        if (page.status != GalleryPageStatus.READY) {
            return null
        }
        return page.items[galleryEntryWithinPage(index, collection.pageSize)]
    }

    fun pinGalleryItem(index: Int?) {
        pinnedGalleryItemIndex = index?.takeIf { it >= 0 }
    }

    fun ensureGalleryItemLoaded(index: Int) {
        val collection = uiState.value.galleryCollection ?: return
        if (index < 0 || index >= collection.totalItemCount) {
            return
        }
        ensureGalleryPageLoaded(pageIndexForGalleryEntry(index, collection.pageSize))
    }

    fun retryGalleryPage(pageIndex: Int) {
        ensureGalleryPageLoaded(pageIndex, force = true)
    }

    fun updateVisibleGalleryPages(visiblePageIndices: Set<Int>) {
        val collection = uiState.value.galleryCollection ?: return
        if (collection.pageCount == 0) {
            return
        }

        val visible = visiblePageIndices
            .filter { it in 0 until collection.pageCount }
            .sorted()
        val pinnedPageIndex = pinnedGalleryItemIndex?.let {
            pageIndexForGalleryEntry(it, collection.pageSize)
        }
        val minVisible = visible.firstOrNull() ?: pinnedPageIndex ?: 0
        val maxVisible = visible.lastOrNull() ?: pinnedPageIndex ?: 0
        val rangeMin = pinnedPageIndex?.let { minOf(minVisible, it) } ?: minVisible
        val rangeMax = pinnedPageIndex?.let { maxOf(maxVisible, it) } ?: maxVisible
        val preloadStart = (rangeMin - GALLERY_PAGE_PRELOAD_RADIUS).coerceAtLeast(0)
        val preloadEnd = (rangeMax + GALLERY_PAGE_PRELOAD_RADIUS).coerceAtMost(collection.pageCount - 1)
        val keepStart = (rangeMin - GALLERY_PAGE_KEEP_RADIUS).coerceAtLeast(0)
        val keepEnd = (rangeMax + GALLERY_PAGE_KEEP_RADIUS).coerceAtMost(collection.pageCount - 1)

        for (pageIndex in preloadStart..preloadEnd) {
            ensureGalleryPageLoaded(pageIndex)
        }

        val nextPages = uiState.value.galleryPages.filterKeys { pageIndex ->
            pageIndex in keepStart..keepEnd ||
                uiState.value.galleryPages[pageIndex]?.status == GalleryPageStatus.LOADING
        }
        if (nextPages.size != uiState.value.galleryPages.size) {
            uiState.value = uiState.value.copy(galleryPages = nextPages)
        }
    }

    private fun ensureGalleryPageLoaded(
        pageIndex: Int,
        force: Boolean = false,
    ) {
        val currentState = uiState.value
        val collection = currentState.galleryCollection ?: return
        if (pageIndex < 0 || pageIndex >= collection.pageCount) {
            return
        }

        val existing = currentState.galleryPages[pageIndex]
        if (!force && (existing?.status == GalleryPageStatus.READY || existing?.status == GalleryPageStatus.LOADING)) {
            return
        }

        val request = currentGalleryRequest(pageSize = collection.pageSize)
        val requestVersion = galleryRequestVersion
        uiState.value = currentState.copy(
            galleryPages = currentState.galleryPages.toMutableMap().apply {
                put(
                    pageIndex,
                    GalleryPageState(
                        status = GalleryPageStatus.LOADING,
                        items = existing?.items.orEmpty(),
                    ),
                )
            },
        )

        viewModelScope.launch {
            runCatching {
                val deviceAuth = refreshPersistedDeviceAuthState()
                withContext(Dispatchers.IO) {
                    loadGalleryPage(
                        request = request,
                        pageIndex = pageIndex,
                        deviceAuth = deviceAuth,
                    )
                }
            }
                .onSuccess { response ->
                    if (!isCurrentGalleryRequest(requestVersion)) {
                        return@onSuccess
                    }
                    val items = response.entries.mapNotNull(::galleryImageItemFromEntry)
                    val nextCollection = collection.copy(
                        totalItemCount = response.total_entry_count.coerceAtLeast(items.size),
                        pageCount = resolveGalleryPageCount(
                            totalItemCount = response.total_entry_count.coerceAtLeast(items.size),
                            pageSize = collection.pageSize,
                        ),
                    )
                    uiState.value = uiState.value.copy(
                        galleryCollection = nextCollection,
                        galleryPages = uiState.value.galleryPages.toMutableMap().apply {
                            put(
                                pageIndex,
                                GalleryPageState(
                                    status = GalleryPageStatus.READY,
                                    items = items,
                                ),
                            )
                        },
                    )
                }
                .onFailure { error ->
                    if (!isCurrentGalleryRequest(requestVersion)) {
                        return@onFailure
                    }
                    uiState.value = uiState.value.copy(
                        galleryPages = uiState.value.galleryPages.toMutableMap().apply {
                            put(
                                pageIndex,
                                GalleryPageState(
                                    status = GalleryPageStatus.ERROR,
                                    error = error.message ?: "Failed to load gallery page",
                                ),
                            )
                        },
                    )
                }
        }
    }

    fun addFolderSyncProfile(): FolderSyncNetworkPolicy? {
        val localFolder = uiState.value.newSyncLocalFolder.trim()
        if (localFolder.isBlank()) {
            setStatus("Error: Local folder path is required")
            return null
        }

        val prefix = normalizedRemotePrefixPath(uiState.value.newSyncPrefix)
        val label = uiState.value.newSyncLabel.trim().ifBlank {
            localFolder.substringAfterLast('/').ifBlank { "Sync Profile" }
        }
        val networkPolicy = FolderSyncNetworkPolicy(
            allowWifi = uiState.value.newSyncAllowWifi,
            allowCellular = uiState.value.newSyncAllowCellular,
            allowOtherConnections = uiState.value.newSyncAllowOtherConnections,
            allowRoaming = uiState.value.newSyncAllowRoaming,
            allowedWifiSsids = parseAllowedWifiSsidsInput(uiState.value.newSyncAllowedWifiSsids),
        ).normalized()
        if (!networkPolicy.hasAnyAllowedTransport()) {
            setStatus("Error: Select at least one allowed network type")
            return null
        }

        val profile = FolderSyncConfig(
            id = UUID.randomUUID().toString(),
            label = label,
            prefix = prefix,
            localFolder = localFolder,
            localFolderTreeUri = uiState.value.newSyncLocalFolderTreeUri?.takeIf { it.isNotBlank() },
            depth = 64,
            enabled = true,
            networkPolicy = networkPolicy,
        )

        val updated = uiState.value.syncProfiles + profile
        uiState.value = uiState.value.copy(
            syncProfiles = updated,
            newSyncLabel = "",
            newSyncPrefix = "",
            remotePrefixPicker = RemotePrefixPickerState(),
            newSyncLocalFolder = "",
            newSyncLocalFolderTreeUri = null,
            newSyncAllowWifi = true,
            newSyncAllowCellular = true,
            newSyncAllowOtherConnections = true,
            newSyncAllowRoaming = false,
            newSyncAllowedWifiSsids = "",
            status = "Added sync profile '${profile.label}'",
        )
        persistFolderSyncProfiles(updated)
        return profile.networkPolicy
    }

    fun setFolderSyncProfileEnabled(profileId: String, enabled: Boolean) {
        val updated = uiState.value.syncProfiles.map { profile ->
            if (profile.id == profileId) profile.copy(enabled = enabled) else profile
        }
        uiState.value = uiState.value.copy(syncProfiles = updated)
        persistFolderSyncProfiles(updated)
    }

    fun restoreFolderSyncProfileAccess(profileId: String, path: String, treeUri: String) {
        val profile = uiState.value.syncProfiles.firstOrNull { it.id == profileId } ?: return
        val restored = runCatching { profile.withRestoredFolderAccess(path, treeUri) }
            .getOrElse { error ->
                setStatus(error.message ?: "Unable to restore folder access")
                return
            }
        if (!FolderSyncEligibilityGate.hasFolderAccess(getApplication(), restored)) {
            setStatus("Read and write folder access is required. Select the folder again.")
            return
        }
        val updated = uiState.value.syncProfiles.map { if (it.id == profileId) restored else it }
        uiState.value = uiState.value.copy(
            syncProfiles = updated,
            folderAccessRequiredProfileIds = uiState.value.folderAccessRequiredProfileIds - profileId,
            status = "Folder access restored for '${profile.label}'",
        )
        persistFolderSyncProfiles(updated)
    }

    fun validateFolderSyncProfileAccessSelection(profileId: String, path: String, treeUri: String): String? {
        val profile = uiState.value.syncProfiles.firstOrNull { it.id == profileId }
            ?: return "Sync profile no longer exists"
        return runCatching { profile.withRestoredFolderAccess(path, treeUri) }
            .fold({ null }, { it.message ?: "Unable to restore folder access" })
    }

    fun removeFolderSyncProfile(profileId: String) {
        val updated = uiState.value.syncProfiles.filterNot { it.id == profileId }
        val updatedHistory = uiState.value.folderSyncHistory.toMutableMap().apply {
            remove(profileId)
        }
        uiState.value = uiState.value.copy(
            syncProfiles = updated,
            folderSyncHistory = updatedHistory,
            status = "Removed sync profile",
        )
        persistFolderSyncProfiles(updated)
    }

    fun updateFolderSyncProfileNetworkPolicy(
        profileId: String,
        networkPolicy: FolderSyncNetworkPolicy,
    ): Boolean {
        val normalizedPolicy = networkPolicy.normalized()
        if (!normalizedPolicy.hasAnyAllowedTransport()) {
            setStatus("Error: Select at least one allowed network type")
            return false
        }

        val targetProfile = uiState.value.syncProfiles.firstOrNull { profile -> profile.id == profileId }
            ?: return false
        val updated = uiState.value.syncProfiles.map { profile ->
            if (profile.id == profileId) {
                profile.copy(networkPolicy = normalizedPolicy)
            } else {
                profile
            }
        }
        uiState.value = uiState.value.copy(
            syncProfiles = updated,
            status = "Updated network rules for '${targetProfile.label}'",
        )
        persistFolderSyncProfiles(updated)
        return true
    }

    fun runFolderSyncNow() {
        val enabledProfiles = uiState.value.syncProfiles.filter { profile -> profile.enabled }
        if (enabledProfiles.isEmpty()) {
            setStatus("No enabled sync profile is configured")
            return
        }
        val eligibleProfiles = FolderSyncEligibilityGate
            .evaluateProfiles(getApplication(), enabledProfiles)
        val firstBlocked = eligibleProfiles.firstOrNull { evaluation -> !evaluation.allowed }
        if (eligibleProfiles.none { evaluation -> evaluation.allowed }) {
            val reason = firstBlocked?.reason ?: "No profile is currently ready to sync"
            setStatus("Sync skipped: $reason")
            return
        }

        FolderSyncScheduler.runNow(getApplication())
        refreshExpandedFolderSyncHistory(force = true)
        setStatus("Requested immediate folder reconciliation")
    }

    fun retryAppConnection() {
        setStatus("Checking app connection")
        viewModelScope.launch {
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    setStatus("Device identity unavailable: ${error.message}")
                    return@launch
                }
            val connectionInput = deviceAuth.connectionBootstrapJson()
            val clientIdentityJson = deviceAuth.toClientIdentityJson()
            if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
                setStatus("Enroll this device before checking the connection")
                return@launch
            }
            val result = withContext(Dispatchers.IO) {
                runCatching {
                    repository.notifyNetworkChanged(
                        connectionInput = connectionInput,
                        serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                        clientIdentityJson = clientIdentityJson,
                    )
                    repository.storeIndex(
                        connectionInput = connectionInput,
                        depth = 1,
                        serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                        clientIdentityJson = clientIdentityJson,
                    )
                }
            }
            uiState.value = uiState.value.copy(
                status = result.fold(
                    onSuccess = { "Connection check succeeded" },
                    onFailure = { error -> "Connection check failed: ${error.message}" },
                ),
            )
        }
    }

    fun toggleFolderSyncHistory(profileId: String) {
        val current = uiState.value.folderSyncHistory[profileId] ?: FolderSyncHistoryState()
        updateFolderSyncHistoryState(profileId) { historyState ->
            historyState.copy(
                expanded = !current.expanded,
                error = if (current.expanded) null else historyState.error,
            )
        }
        val next = uiState.value.folderSyncHistory[profileId] ?: FolderSyncHistoryState()
        if (next.expanded && (next.records.isEmpty() || isHistoryStale(next))) {
            refreshFolderSyncHistory(profileId)
        }
    }

    fun setFolderSyncHistoryFilter(
        profileId: String,
        filter: FolderSyncActivityFilter,
    ) {
        updateFolderSyncHistoryState(profileId) { historyState ->
            historyState.copy(filter = filter)
        }
    }

    fun loadMoreFolderSyncHistory(profileId: String) {
        val current = uiState.value.folderSyncHistory[profileId] ?: return
        if (current.loading || current.nextBeforeId == null) {
            return
        }
        refreshFolderSyncHistory(
            profileId = profileId,
            beforeId = current.nextBeforeId,
            append = true,
        )
    }

    fun startWebUi() {
        webUiSessionBackgroundGrace.cancel()
        val operationGeneration = webUiNativeLifecycle.nextGeneration()
        webUiBackgroundStopJob?.cancel()
        webUiBackgroundStopJob = null
        uiState.value.webUiSession?.let { session ->
            EmbeddedWebUiSessionRegistry.activate(session)
            uiState.value = uiState.value.copy(status = "Web UI ready.")
            return
        }
        webUiStartLoadingOwnership.begin(operationGeneration)
        uiState.value = uiState.value.copy(
            loading = true,
            webUiSession = null,
            status = "Starting Web UI...",
        )
        viewModelScope.launch {
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    finishWebUiStartIfOwner(operationGeneration) {
                        it.copy(
                            loading = false,
                            webUiSession = null,
                            status = "Device identity unavailable: ${error.message}",
                        )
                    }
                    return@launch
                }
            val connectionInput = deviceAuth.connectionBootstrapJson()
            val clientIdentityJson = deviceAuth.toClientIdentityJson()
            if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
                finishWebUiStartIfOwner(operationGeneration) {
                    it.copy(
                        loading = false,
                        webUiSession = null,
                        status = "Enroll this device before opening the Web UI.",
                    )
                }
                return@launch
            }
            var startedSession: EmbeddedWebUiSession? = null
            val result = try {
                val started = withContext(Dispatchers.IO) {
                    webUiNativeLifecycle.runIfCurrent(operationGeneration) {
                        startedSession = repository.startWebUi(
                            connectionInput,
                            deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                            clientIdentityJson,
                        )
                    }
                }
                if (!started || !webUiNativeLifecycle.isCurrent(operationGeneration)) {
                    finishWebUiStartIfOwner(operationGeneration) { state ->
                        state.copy(loading = false)
                    }
                    return@launch
                }
                Result.success(requireNotNull(startedSession))
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                Result.failure(error)
            }
            if (!webUiNativeLifecycle.isCurrent(operationGeneration)) {
                finishWebUiStartIfOwner(operationGeneration) { state ->
                    state.copy(loading = false)
                }
                return@launch
            }
            runCatching { refreshPersistedDeviceAuthState() }
                .onFailure { error ->
                    finishWebUiStartIfOwner(operationGeneration) {
                        it.copy(
                            loading = false,
                            status = "Device identity unavailable: ${error.message}",
                        )
                    }
                    return@launch
                }
            if (!webUiNativeLifecycle.isCurrent(operationGeneration)) {
                finishWebUiStartIfOwner(operationGeneration) { state ->
                    state.copy(loading = false)
                }
                return@launch
            }
            result
                .onSuccess { session ->
                    finishWebUiStartIfOwner(operationGeneration) {
                        EmbeddedWebUiSessionRegistry.activate(session)
                        it.copy(
                            loading = false,
                            webUiSession = session,
                            status = "Web UI ready.",
                        )
                    }
                }
                .onFailure { error ->
                    finishWebUiStartIfOwner(operationGeneration) {
                        it.copy(
                            loading = false,
                            status = "Error: ${error.message}",
                        )
                    }
                }
        }
    }

    private fun finishWebUiStartIfOwner(
        operationGeneration: Long,
        update: (MainUiState) -> MainUiState,
    ) {
        if (webUiStartLoadingOwnership.releaseIfOwner(operationGeneration)) {
            uiState.value = update(uiState.value)
        }
    }

    private fun stopWebUiAfterBackgroundGrace() {
        if (
            uiState.value.webUiSession == null ||
                uiObservationGate.observationJobsActive ||
                PrivateWebServiceBrowserSession.isActive()
        ) {
            return
        }
        EmbeddedWebUiSessionRegistry.clear()
        val operationGeneration = webUiNativeLifecycle.nextGeneration()
        webUiBackgroundStopJob?.cancel()
        webUiBackgroundStopJob = viewModelScope.launch {
            try {
                withContext(Dispatchers.IO) {
                    webUiNativeLifecycle.runIfCurrent(operationGeneration) {
                        repository.stopWebUi()
                    }
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                Log.w("MainViewModel", "Failed to stop Web UI", error)
            }
        }
        uiState.value = uiState.value.copy(webUiSession = null)
    }

    private fun stopWebUiAfterCleared(cleanupGeneration: Long) {
        clearedWebUiCleanupScope.launch {
            try {
                webUiNativeLifecycle.runIfCurrent(cleanupGeneration) {
                    repository.stopWebUi()
                }
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                Log.w("MainViewModel", "Failed to stop cleared Web UI", error)
            } finally {
                clearedWebUiCleanupScope.cancel()
            }
        }
    }

    fun enrollDevice() {
        val bootstrapJson = uiState.value.bootstrapInput.trim()
        if (bootstrapJson.isBlank()) {
            val detail = "Bootstrap claim or bundle is required"
            uiState.value = uiState.value.copy(
                status = "Error: $detail",
                enrollmentDiagnostics = newEnrollmentDiagnostics().withEnrollmentDiagnosticStatus(
                    stepId = EnrollmentDiagnosticStepId.BOOTSTRAP,
                    status = EnrollmentDiagnosticStepStatus.FAILED,
                    detail = detail,
                ),
            )
            return
        }

        val label = uiState.value.deviceLabelInput.trim().takeIf { it.isNotBlank() }
        val existingDeviceId = deviceAuthState.deviceId.takeIf { it.isNotBlank() }
        uiState.value = uiState.value.copy(
            loading = true,
            status = "Enrolling device...",
            enrollmentDiagnostics = newEnrollmentDiagnostics().withEnrollmentDiagnosticStatus(
                stepId = EnrollmentDiagnosticStepId.BOOTSTRAP,
                status = EnrollmentDiagnosticStepStatus.IN_PROGRESS,
            ),
        )
        viewModelScope.launch {
            val authState = try {
                withContext(Dispatchers.IO) {
                    repository.enrollWithBootstrap(
                        bootstrapJson = bootstrapJson,
                        deviceId = existingDeviceId,
                        label = label,
                    )
                }
            } catch (error: Throwable) {
                finishEnrollmentWithError(EnrollmentDiagnosticStepId.BOOTSTRAP, error)
                return@launch
            }

            uiState.value = uiState.value.copy(
                status = "Verifying enrollment...",
                enrollmentDiagnostics = uiState.value.enrollmentDiagnostics
                    .withEnrollmentDiagnosticStatus(
                        stepId = EnrollmentDiagnosticStepId.BOOTSTRAP,
                        status = EnrollmentDiagnosticStepStatus.SUCCEEDED,
                    )
                    .withEnrollmentDiagnosticStatus(
                        stepId = EnrollmentDiagnosticStepId.VERIFY_ACCESS,
                        status = EnrollmentDiagnosticStepStatus.IN_PROGRESS,
                        detail = enrollmentVerificationProgressDetail(
                            elapsedMs = 0L,
                            connectionRoutes = null,
                        ),
                    ),
            )
            val verificationStartedAtNanos = System.nanoTime()
            startEnrollmentVerificationMonitor(authState, verificationStartedAtNanos)
            Log.i(ENROLLMENT_LOG_TAG, "signed access verification started")
            val verification: EnrollmentAccessVerification
            try {
                verification = withContext(Dispatchers.IO) {
                    repository.verifyEnrollmentAccess(authState)
                }
            } catch (error: Throwable) {
                finishEnrollmentWithError(EnrollmentDiagnosticStepId.VERIFY_ACCESS, error)
                return@launch
            }
            stopEnrollmentVerificationMonitor()
            Log.i(
                ENROLLMENT_LOG_TAG,
                enrollmentVerificationSuccessDetail(verification),
            )

            uiState.value = uiState.value.copy(
                status = "Saving device identity...",
                enrollmentDiagnostics = uiState.value.enrollmentDiagnostics
                    .withEnrollmentDiagnosticStatus(
                        stepId = EnrollmentDiagnosticStepId.VERIFY_ACCESS,
                        status = EnrollmentDiagnosticStepStatus.SUCCEEDED,
                        detail = enrollmentVerificationSuccessDetail(verification),
                    )
                    .withEnrollmentDiagnosticStatus(
                        stepId = EnrollmentDiagnosticStepId.SAVE_IDENTITY,
                        status = EnrollmentDiagnosticStepStatus.IN_PROGRESS,
                    ),
            )
            try {
                withContext(Dispatchers.IO) {
                    EmbeddedWebUiSessionRegistry.clear()
                    webUiNativeLifecycle.invalidatePendingOperations()
                    webUiNativeLifecycle.run {
                        repository.stopWebUi()
                    }
                    BerryKeepPreferences.setDeviceAuthState(getApplication(), authState)
                    FolderSyncScheduler.reschedule(getApplication(), resetOutageBackoff = true)
                }
            } catch (error: Throwable) {
                finishEnrollmentWithError(EnrollmentDiagnosticStepId.SAVE_IDENTITY, error)
                return@launch
            }

            stopConnectionRoutesMonitor()
            deviceAuthState = authState
            uiState.value = uiState.value.copy(
                loading = false,
                deviceIdentity = authState.toDeviceIdentityUiState(),
                nodePriorityOverrides = authState.nodePriorityOverrides(),
                bootstrapInput = "",
                deviceLabelInput = authState.label.orEmpty(),
                enrollmentDiagnostics = uiState.value.enrollmentDiagnostics
                    .withEnrollmentDiagnosticStatus(
                        stepId = EnrollmentDiagnosticStepId.SAVE_IDENTITY,
                        status = EnrollmentDiagnosticStepStatus.SUCCEEDED,
                    ),
                connectionRoutes = null,
                connectionRoutesError = null,
                connectionRoutesLastLoadedUnixMs = 0L,
                selectedSection = MainSection.HOME,
                galleryShowSensitiveContent = false,
                webUiSession = null,
                status = "Device enrolled: ${authState.deviceId}",
            )
            if (uiState.value.titleLatencyMonitorSettings.enabled) {
                configureTitleLatencyMonitor()
            }
        }
    }

    private fun finishEnrollmentWithError(
        stepId: EnrollmentDiagnosticStepId,
        error: Throwable,
    ) {
        stopEnrollmentVerificationMonitor()
        val detail = enrollmentDiagnosticErrorDetail(error)
        if (stepId == EnrollmentDiagnosticStepId.VERIFY_ACCESS) {
            Log.e(ENROLLMENT_LOG_TAG, detail, error)
        }
        uiState.value = uiState.value.copy(
            loading = false,
            status = "Error: $detail",
            enrollmentDiagnostics = uiState.value.enrollmentDiagnostics.withEnrollmentDiagnosticStatus(
                stepId = stepId,
                status = EnrollmentDiagnosticStepStatus.FAILED,
                detail = detail,
            ),
        )
    }

    private fun <T> execute(
        loadingMessage: String,
        action: suspend (DeviceAuthState) -> T,
        successMessage: (T) -> String,
        onSuccess: (T) -> Unit = {},
    ) {
        uiState.value = uiState.value.copy(loading = true, status = loadingMessage)
        viewModelScope.launch {
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    uiState.value = uiState.value.copy(
                        loading = false,
                        status = "Device identity unavailable: ${error.message}",
                    )
                    return@launch
                }
            val result = try {
                Result.success(
                    withContext(Dispatchers.IO) {
                        action(deviceAuth)
                    },
                )
            } catch (error: CancellationException) {
                throw error
            } catch (error: Throwable) {
                Result.failure(error)
            }
            runCatching { refreshPersistedDeviceAuthState() }
                .onFailure { error ->
                    uiState.value = uiState.value.copy(
                        loading = false,
                        status = "Device identity unavailable: ${error.message}",
                    )
                    return@launch
                }
            result
                .onSuccess { value ->
                    onSuccess(value)
                    uiState.value = uiState.value.copy(
                        loading = false,
                        status = successMessage(value),
                    )
                }
                .onFailure { error ->
                    uiState.value = uiState.value.copy(
                        loading = false,
                        status = "Error: ${error.message}",
                    )
                }
        }
    }

    private fun startFolderSyncStatusMonitor() {
        if (
            !uiObservationGate.observationJobsActive ||
            folderSyncStatusMonitorJob?.isActive == true
        ) {
            return
        }
        folderSyncStatusMonitorJob = viewModelScope.launch {
            var historyRefreshTick = 0
            while (isActive) {
                val stateSnapshot = uiState.value
                val result = withContext(Dispatchers.IO) {
                    val status = runCatching { repository.getContinuousFolderSyncStatus() }
                        .getOrDefault(FolderSyncServiceStatus())
                    val eligibility = runCatching {
                        FolderSyncEligibilityGate.evaluateProfiles(getApplication(), stateSnapshot.syncProfiles)
                    }.getOrDefault(emptyList())
                    FolderSyncPollResult(
                        folderSyncStatus = status,
                        folderAccessRequiredProfileIds = eligibility
                            .filter { it.folderAccessRequired }
                            .mapTo(linkedSetOf()) { it.profile.id },
                        globalFolderSyncStatus = buildGlobalFolderSyncStatus(
                            state = stateSnapshot,
                            runtimeStatus = status,
                            previousStatus = stateSnapshot.globalFolderSyncStatus,
                            eligibility = eligibility,
                        ),
                    )
                }
                val currentState = uiState.value
                if (canApplyFolderSyncPollResult(stateSnapshot, currentState)) {
                    uiState.value = currentState.withFolderSyncPollResult(result)
                }
                historyRefreshTick += 1
                if (historyRefreshTick >= 5) {
                    historyRefreshTick = 0
                    refreshExpandedFolderSyncHistory()
                }
                delay(1_000)
            }
        }
    }

    private fun stopFolderSyncStatusMonitor() {
        folderSyncStatusMonitorJob?.cancel()
        folderSyncStatusMonitorJob = null
    }

    private fun startTaskQueueStatusMonitor() {
        if (
            !uiObservationGate.observationJobsActive ||
            uiState.value.selectedSection != MainSection.HOME ||
            taskQueueStatusMonitorJob?.isActive == true
        ) {
            return
        }
        taskQueueStatusMonitorJob = viewModelScope.launch {
            while (isActive) {
                val authState = deviceAuthState
                val connectionInput = authState.connectionBootstrapJson()
                val clientIdentityJson = authState.toClientIdentityJson()
                if (connectionInput.isNotBlank() && !clientIdentityJson.isNullOrBlank()) {
                    val snapshot = withContext(Dispatchers.IO) {
                        runCatching {
                            repository.getClusterTaskQueueStatus(
                                connectionInput = connectionInput,
                                serverCaPem = authState.serverCaPem?.takeIf { it.isNotBlank() },
                                clientIdentityJson = clientIdentityJson,
                            )
                        }
                    }
                    snapshot.onSuccess { taskQueues ->
                        uiState.value = uiState.value.copy(
                            clusterTaskQueues = taskQueues,
                            clusterTaskQueuesError = null,
                        )
                    }.onFailure { error ->
                        uiState.value = uiState.value.copy(
                            clusterTaskQueuesError = error.message ?: "Task queue status is unavailable",
                        )
                    }
                }
                delay(TASK_QUEUE_STATUS_POLL_MS)
            }
        }
    }

    private fun stopTaskQueueStatusMonitor() {
        taskQueueStatusMonitorJob?.cancel()
        taskQueueStatusMonitorJob = null
    }

    private fun startAppConnectionStatusMonitor() {
        if (
            !uiObservationGate.observationJobsActive ||
            appConnectionStatusMonitorJob?.isActive == true
        ) {
            return
        }
        appConnectionStatusMonitorJob = viewModelScope.launch {
            RustPreferencesBridge.appConnectionStatus()
                .filterNotNull()
                .collect { connectionStatus ->
                    if (uiState.value.appConnectionStatus != connectionStatus) {
                        uiState.value = uiState.value.copy(
                            appConnectionStatus = connectionStatus,
                        )
                    }
                }
        }
    }

    private fun stopAppConnectionStatusMonitor() {
        appConnectionStatusMonitorJob?.cancel()
        appConnectionStatusMonitorJob = null
    }

    private fun buildGlobalFolderSyncStatus(
        state: MainUiState,
        runtimeStatus: FolderSyncServiceStatus,
        previousStatus: GlobalFolderSyncStatus? = state.globalFolderSyncStatus,
        eligibility: List<FolderSyncProfileEligibility>? = null,
    ): GlobalFolderSyncStatus {
        val enabledProfiles = state.syncProfiles.filter { profile -> profile.enabled }
        val enrollmentReady = state.deviceIdentity.isEnrolled
        val blockedProfiles = if (enrollmentReady) {
            (eligibility ?: runCatching {
                FolderSyncEligibilityGate
                    .evaluateProfiles(getApplication(), enabledProfiles)
            }.getOrDefault(emptyList()))
                .filterNot { evaluation -> evaluation.allowed }
        } else {
            emptyList()
        }
        val execution = FolderSyncExecutionCoordinator.snapshot()
        return mergeGlobalFolderSyncStatus(
            configs = state.syncProfiles,
            runtimeStatus = runtimeStatus,
            previousStatus = previousStatus,
            blockedProfileCount = blockedProfiles.size,
            blockedReason = blockedProfiles.firstOrNull()?.reason,
            enrollmentReady = enrollmentReady,
            oneShotRunning = execution.oneShotRunning,
            oneShotProfileLabel = execution.oneShotProfileLabel,
        )
    }

    private fun refreshExpandedFolderSyncHistory(force: Boolean = false) {
        if (uiState.value.selectedSection != MainSection.SYNC) {
            return
        }
        val historyStates = uiState.value.folderSyncHistory
        historyStates.forEach { (profileId, historyState) ->
            if (!historyState.expanded || historyState.loading) {
                return@forEach
            }
            if (force || isHistoryStale(historyState)) {
                refreshFolderSyncHistory(profileId)
            }
        }
    }

    private fun refreshFolderSyncHistory(
        profileId: String,
        beforeId: Long? = null,
        append: Boolean = false,
    ) {
        val profile = uiState.value.syncProfiles.firstOrNull { it.id == profileId } ?: return
        val existing = uiState.value.folderSyncHistory[profileId] ?: FolderSyncHistoryState()
        if (existing.loading) {
            return
        }

        val limit = if (append) {
            FOLDER_SYNC_HISTORY_PAGE_SIZE
        } else {
            existing.records.size.coerceAtLeast(FOLDER_SYNC_HISTORY_PAGE_SIZE)
        }
        updateFolderSyncHistoryState(profileId) { historyState ->
            historyState.copy(
                expanded = true,
                loading = true,
                error = null,
            )
        }

        viewModelScope.launch {
            val connectionInput = runCatching {
                refreshPersistedDeviceAuthState().connectionBootstrapJson()
            }.getOrElse { error ->
                updateFolderSyncHistoryState(profileId) { historyState ->
                    historyState.copy(
                        expanded = true,
                        loading = false,
                        error = error.message ?: "Device identity is unavailable",
                    )
                }
                uiState.value = uiState.value.copy(
                    status = "Device identity unavailable: ${error.message}",
                )
                return@launch
            }
            runCatching {
                withContext(Dispatchers.IO) {
                    repository.getFolderSyncModificationHistory(
                        connectionInput = connectionInput,
                        profile = profile,
                        limit = limit,
                        beforeId = beforeId,
                    )
                }
            }
                .onSuccess { history ->
                    updateFolderSyncHistoryState(profileId) { historyState ->
                        val nextRecords = if (append) {
                            (historyState.records + history.records).distinctBy { record -> record.id }
                        } else {
                            history.records
                        }
                        historyState.copy(
                            expanded = true,
                            records = nextRecords,
                            nextBeforeId = history.nextBeforeId,
                            loading = false,
                            error = null,
                            lastLoadedElapsedRealtimeMs = SystemClock.elapsedRealtime(),
                        )
                    }
                }
                .onFailure { error ->
                    updateFolderSyncHistoryState(profileId) { historyState ->
                        historyState.copy(
                            expanded = true,
                            loading = false,
                            error = error.message ?: "Failed to load recent activity",
                        )
                    }
                }
        }
    }

    private fun updateFolderSyncHistoryState(
        profileId: String,
        transform: (FolderSyncHistoryState) -> FolderSyncHistoryState,
    ) {
        val current = uiState.value.folderSyncHistory[profileId] ?: FolderSyncHistoryState()
        val updated = uiState.value.folderSyncHistory.toMutableMap().apply {
            put(profileId, transform(current))
        }
        uiState.value = uiState.value.copy(folderSyncHistory = updated)
    }

    private fun isHistoryStale(historyState: FolderSyncHistoryState): Boolean {
        return SystemClock.elapsedRealtime() - historyState.lastLoadedElapsedRealtimeMs >=
            FOLDER_SYNC_HISTORY_REFRESH_MS
    }

    private data class GalleryRequest(
        val mode: GalleryViewMode,
        val currentDirectoryDocumentId: String,
        val currentDirectoryPath: String,
        val breadcrumbs: List<GalleryBreadcrumbItem>,
        val sort: GallerySortOption,
        val captureTimestampRange: GalleryCaptureTimestampRange,
        val showSensitiveContent: Boolean,
        val pageSize: Int,
    )

    private data class GalleryLoadSnapshot(
        val mode: GalleryViewMode,
        val currentDirectoryDocumentId: String,
        val currentDirectoryPath: String,
        val breadcrumbs: List<GalleryBreadcrumbItem>,
        val directories: List<GalleryDirectoryItem>,
        val collection: GalleryCollectionState,
        val firstPageItems: List<GalleryImageItem>,
    )

    private fun currentGalleryRequest(pageSize: Int): GalleryRequest {
        val current = uiState.value
        return GalleryRequest(
            mode = current.galleryMode,
            currentDirectoryDocumentId = current.galleryCurrentDirectoryDocumentId,
            currentDirectoryPath = current.galleryCurrentDirectoryPath,
            breadcrumbs = current.galleryBreadcrumbs,
            sort = current.gallerySort,
            captureTimestampRange = current.galleryCaptureDateRange.toTimestampRange(),
            showSensitiveContent = current.galleryShowSensitiveContent,
            pageSize = pageSize.coerceAtLeast(1),
        )
    }

    private suspend fun loadGalleryState(
        request: GalleryRequest,
        deviceAuth: DeviceAuthState,
    ): GalleryLoadSnapshot {
        return when (request.mode) {
            GalleryViewMode.FLATTENED_ALL_IMAGES ->
                loadFlattenedGalleryState(request, deviceAuth)
            GalleryViewMode.CURRENT_DIRECTORY ->
                loadCurrentDirectoryGalleryState(request, deviceAuth)
        }
    }

    private suspend fun loadFlattenedGalleryState(
        request: GalleryRequest,
        deviceAuth: DeviceAuthState,
    ): GalleryLoadSnapshot {
        val firstPage = repository.storeIndexImagePage(
            connectionInput = deviceAuth.connectionBootstrapJson(),
            prefix = null,
            depth = GALLERY_FLATTENED_DEPTH,
            offset = 0,
            limit = request.pageSize,
            sort = resolveGalleryStoreSortOrder(request.sort),
            capturedFromUnix = request.captureTimestampRange.fromUnix,
            capturedUntilUnix = request.captureTimestampRange.untilUnix,
            excludeLabels = if (request.showSensitiveContent) emptyList() else listOf("private", "nsfw"),
            serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
            clientIdentityJson = deviceAuth.toClientIdentityJson(),
        )
        val items = firstPage.entries.mapNotNull(::galleryImageItemFromEntry)
        val totalItemCount = firstPage.total_entry_count.coerceAtLeast(items.size)
        return GalleryLoadSnapshot(
            mode = GalleryViewMode.FLATTENED_ALL_IMAGES,
            currentDirectoryDocumentId = GALLERY_ROOT_DOCUMENT_ID,
            currentDirectoryPath = GALLERY_ROOT_PATH,
            breadcrumbs = emptyList(),
            directories = emptyList(),
            collection = GalleryCollectionState(
                totalItemCount = totalItemCount,
                pageSize = request.pageSize,
                pageCount = resolveGalleryPageCount(totalItemCount, request.pageSize),
            ),
            firstPageItems = items,
        )
    }

    private suspend fun loadCurrentDirectoryGalleryState(
        request: GalleryRequest,
        deviceAuth: DeviceAuthState,
    ): GalleryLoadSnapshot {
        val connectionInput = deviceAuth.connectionBootstrapJson()
        val serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() }
        val clientIdentityJson = deviceAuth.toClientIdentityJson()
        val prefix = galleryPrefixForPath(request.currentDirectoryPath)
        val listing = repository.storeIndexDirectoryListing(
            connectionInput = connectionInput,
            prefix = prefix,
            serverCaPem = serverCaPem,
            clientIdentityJson = clientIdentityJson,
        )
        val firstPage = repository.storeIndexImagePage(
            connectionInput = connectionInput,
            prefix = prefix,
            depth = 1,
            offset = 0,
            limit = request.pageSize,
            sort = resolveGalleryStoreSortOrder(request.sort),
            capturedFromUnix = request.captureTimestampRange.fromUnix,
            capturedUntilUnix = request.captureTimestampRange.untilUnix,
            excludeLabels = if (request.showSensitiveContent) emptyList() else listOf("private", "nsfw"),
            serverCaPem = serverCaPem,
            clientIdentityJson = clientIdentityJson,
        )
        val directories = galleryDirectoryItems(listing.entries)
        val items = firstPage.entries.mapNotNull(::galleryImageItemFromEntry)
        val totalItemCount = firstPage.total_entry_count.coerceAtLeast(items.size)

        return GalleryLoadSnapshot(
            mode = GalleryViewMode.CURRENT_DIRECTORY,
            currentDirectoryDocumentId = request.currentDirectoryDocumentId,
            currentDirectoryPath = request.currentDirectoryPath,
            breadcrumbs = request.breadcrumbs,
            directories = directories,
            collection = GalleryCollectionState(
                totalItemCount = totalItemCount,
                pageSize = request.pageSize,
                pageCount = resolveGalleryPageCount(totalItemCount, request.pageSize),
            ),
            firstPageItems = items,
        )
    }

    private suspend fun loadGalleryPage(
        request: GalleryRequest,
        pageIndex: Int,
        deviceAuth: DeviceAuthState,
    ): StoreIndexResponse {
        val pageSize = request.pageSize.coerceAtLeast(1)
        val offset = pageIndex.coerceAtLeast(0) * pageSize
        return repository.storeIndexImagePage(
            connectionInput = deviceAuth.connectionBootstrapJson(),
            prefix = when (request.mode) {
                GalleryViewMode.FLATTENED_ALL_IMAGES -> null
                GalleryViewMode.CURRENT_DIRECTORY -> galleryPrefixForPath(request.currentDirectoryPath)
            },
            depth = when (request.mode) {
                GalleryViewMode.FLATTENED_ALL_IMAGES -> GALLERY_FLATTENED_DEPTH
                GalleryViewMode.CURRENT_DIRECTORY -> 1
            },
            offset = offset,
            limit = pageSize,
            sort = resolveGalleryStoreSortOrder(request.sort),
            capturedFromUnix = request.captureTimestampRange.fromUnix,
            capturedUntilUnix = request.captureTimestampRange.untilUnix,
            excludeLabels = if (request.showSensitiveContent) emptyList() else listOf("private", "nsfw"),
            serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
            clientIdentityJson = deviceAuth.toClientIdentityJson(),
        )
    }

    internal suspend fun refreshPersistedDeviceAuthState(): DeviceAuthState {
        val persisted = withContext(Dispatchers.IO) {
            BerryKeepPreferences.getDeviceAuthState(getApplication())
        }
        val previousDeviceId = deviceAuthState.deviceId
        deviceAuthState = persisted
        val identity = persisted.toDeviceIdentityUiState()
        val nodePriorityOverrides = persisted.nodePriorityOverrides()
        if (
            identity != uiState.value.deviceIdentity ||
            nodePriorityOverrides != uiState.value.nodePriorityOverrides
        ) {
            uiState.value = uiState.value.copy(
                deviceIdentity = identity,
                nodePriorityOverrides = nodePriorityOverrides,
            )
        }
        if (
            previousDeviceId.isNotBlank() &&
                persisted.deviceId.isNotBlank() &&
                previousDeviceId != persisted.deviceId &&
                uiState.value.galleryShowSensitiveContent
        ) {
            uiState.value = uiState.value.copy(galleryShowSensitiveContent = false)
        }
        return persisted
    }

    private fun runTimingDiagnosticsOperation(
        actionDescription: String,
        markInProgress: (MainUiState) -> MainUiState,
        request: (TimingDiagnosticsCredentials) -> ConnectionRouteSnapshot,
        onSuccess: (MainUiState, ConnectionRouteSnapshot) -> MainUiState,
    ) {
        stopConnectionRoutesMonitor()
        uiState.value = markInProgress(uiState.value)
        viewModelScope.launch {
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    uiState.value = uiState.value.copy(
                        connectionRoutesError = error.message,
                        status = "Device identity unavailable: ${error.message}",
                    )
                    finishTimingDiagnosticsOperation()
                    return@launch
                }
            val credentials = timingDiagnosticsCredentialsOrNull(
                actionDescription = actionDescription,
                deviceAuth = deviceAuth,
            ) ?: run {
                finishTimingDiagnosticsOperation()
                return@launch
            }
            runCatching {
                withContext(Dispatchers.IO) {
                    request(credentials)
                }
            }
                .onSuccess { snapshot ->
                    uiState.value = onSuccess(uiState.value, snapshot)
                }
                .onFailure { error ->
                    val detail = error.message ?: "unknown error"
                    uiState.value = uiState.value.copy(
                        connectionRoutesError = detail,
                        status = "Failed to $actionDescription: $detail",
                    )
                }
            finishTimingDiagnosticsOperation()
        }
    }

    private fun timingDiagnosticsCredentialsOrNull(
        actionDescription: String,
        deviceAuth: DeviceAuthState,
    ): TimingDiagnosticsCredentials? {
        val connectionInput = deviceAuth.connectionBootstrapJson()
        val clientIdentityJson = deviceAuth.toClientIdentityJson()
        if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
            val message = "Enroll this device to $actionDescription."
            uiState.value = uiState.value.copy(
                connectionRoutesError = message,
                status = message,
            )
            return null
        }
        return TimingDiagnosticsCredentials(
            connectionInput = connectionInput,
            serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
            clientIdentityJson = clientIdentityJson,
        )
    }

    private fun finishTimingDiagnosticsOperation() {
        uiState.value = uiState.value.copy(
            timingMeasurementResetting = false,
            timingStoreIndexTestRunning = false,
        )
        resumeConnectionRoutesMonitorIfNeeded()
    }

    private fun resumeConnectionRoutesMonitorIfNeeded() {
        if (
            uiObservationGate.observationJobsActive &&
            uiState.value.selectedSection.isConnectionDiagnosticsSection()
        ) {
            startConnectionRoutesMonitor()
        }
    }

    private fun configureTitleLatencyMonitor() {
        val operationGeneration = titleLatencyNativeControlGate.next()
        titleLatencyConfigurationJob?.cancel()
        titleLatencyConfigurationJob = null
        stopTitleLatencyStatusMonitor()

        val settings = uiState.value.titleLatencyMonitorSettings
        titleLatencyConfigurationJob = viewModelScope.launch {
            if (!titleLatencyNativeControlGate.isCurrent(operationGeneration)) {
                return@launch
            }
            val deviceAuth = runCatching { refreshPersistedDeviceAuthState() }
                .getOrElse { error ->
                    if (!titleLatencyNativeControlGate.isCurrent(operationGeneration)) {
                        return@launch
                    }
                    uiState.value = uiState.value.withTitleLatencyPollResult(
                        TitleLatencyProbeStatus(
                            state = "failed",
                            error = error.message ?: "Device identity is unavailable",
                        ),
                    )
                    titleLatencyConfigurationJob = null
                    return@launch
                }
            val connectionInput = deviceAuth.connectionBootstrapJson()
            val clientIdentityJson = deviceAuth.toClientIdentityJson()
            if (!titleLatencyNativeControlGate.isCurrent(operationGeneration)) {
                return@launch
            }
            if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
                uiState.value = uiState.value.withTitleLatencyPollResult(TitleLatencyProbeStatus())
                titleLatencyConfigurationJob = null
                return@launch
            }
            val configured = withContext(Dispatchers.IO) {
                titleLatencyNativeControlMutex.withLock {
                    if (!titleLatencyNativeControlGate.isCurrent(operationGeneration)) {
                        null
                    } else {
                        runCatching {
                            repository.configureTitleLatencyMonitor(
                                connectionInput = connectionInput,
                                serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                                clientIdentityJson = clientIdentityJson,
                                settings = settings,
                            )
                        }
                    }
                }
            } ?: return@launch
            if (
                !isActive ||
                !titleLatencyNativeControlGate.isCurrent(operationGeneration)
            ) {
                return@launch
            }

            val initialStatus = configured.getOrElse { error ->
                TitleLatencyProbeStatus(
                    state = "failed",
                    error = error.message ?: "Failed to configure the title latency monitor",
                )
            }
            uiState.value = uiState.value.withTitleLatencyPollResult(initialStatus)
            titleLatencyConfigurationJob = null
            if (configured.isSuccess && settings.enabled) {
                startTitleLatencyStatusMonitor()
            }
        }
    }

    private fun startTitleLatencyStatusMonitor() {
        if (
            !uiObservationGate.observationJobsActive ||
            !uiState.value.titleLatencyMonitorSettings.enabled ||
            titleLatencyConfigurationJob?.isActive == true ||
            titleLatencyStatusMonitorJob?.isActive == true
        ) {
            return
        }
        titleLatencyStatusMonitorJob = viewModelScope.launch {
            while (isActive) {
                delay(TITLE_LATENCY_STATUS_POLL_MS)
                val nextStatus = withContext(Dispatchers.IO) {
                    runCatching { repository.getTitleLatencyStatus() }.getOrNull()
                } ?: continue
                uiState.value = uiState.value.withTitleLatencyPollResult(nextStatus)
            }
        }
    }

    private fun stopTitleLatencyStatusMonitor() {
        titleLatencyStatusMonitorJob?.cancel()
        titleLatencyStatusMonitorJob = null
    }

    private fun startConnectionRoutesMonitor() {
        if (
            !uiObservationGate.observationJobsActive ||
            connectionRoutesMonitorJob?.isActive == true
        ) {
            return
        }
        connectionRoutesMonitorJob = viewModelScope.launch {
            loadConnectionRoutes(
                refresh = false,
                showLoading = uiState.value.connectionRoutes == null,
                statusOnFailure = false,
            )
            while (isActive) {
                delay(CONNECTION_ROUTE_SNAPSHOT_POLL_MS)
                if (uiState.value.connectionRoutesLoading) {
                    continue
                }
                loadConnectionRoutes(
                    refresh = false,
                    showLoading = false,
                    statusOnFailure = false,
                )
            }
        }
    }

    private fun stopConnectionRoutesMonitor() {
        connectionRoutesMonitorJob?.cancel()
        connectionRoutesMonitorJob = null
    }

    private fun startEnrollmentVerificationMonitor(
        authState: DeviceAuthState,
        startedAtNanos: Long,
    ) {
        stopEnrollmentVerificationMonitor()
        enrollmentVerificationMonitorJob = viewModelScope.launch {
            while (isActive) {
                delay(ENROLLMENT_VERIFICATION_POLL_MS)
                val routes = withContext(Dispatchers.IO) {
                    runCatching {
                        repository.getConnectionRouteSnapshot(
                            connectionInput = authState.connectionBootstrapJson(),
                            serverCaPem = authState.serverCaPem?.takeIf { it.isNotBlank() },
                            clientIdentityJson = authState.toClientIdentityJson(),
                            refresh = false,
                        )
                    }.getOrNull()
                }
                val detail = enrollmentVerificationProgressDetail(
                    elapsedMs = elapsedMillisSince(startedAtNanos),
                    connectionRoutes = routes,
                )
                val diagnostic = uiState.value.enrollmentDiagnostics
                    .firstOrNull { it.id == EnrollmentDiagnosticStepId.VERIFY_ACCESS }
                if (diagnostic?.status != EnrollmentDiagnosticStepStatus.IN_PROGRESS) {
                    return@launch
                }
                uiState.value = uiState.value.copy(
                    enrollmentDiagnostics = uiState.value.enrollmentDiagnostics
                        .withEnrollmentDiagnosticStatus(
                            stepId = EnrollmentDiagnosticStepId.VERIFY_ACCESS,
                            status = EnrollmentDiagnosticStepStatus.IN_PROGRESS,
                            detail = detail,
                        ),
                )
                Log.i(ENROLLMENT_LOG_TAG, detail)
            }
        }
    }

    private fun stopEnrollmentVerificationMonitor() {
        enrollmentVerificationMonitorJob?.cancel()
        enrollmentVerificationMonitorJob = null
    }

    private fun elapsedMillisSince(startedAtNanos: Long): Long {
        return ((System.nanoTime() - startedAtNanos) / 1_000_000L).coerceAtLeast(0L)
    }

    private suspend fun loadConnectionRoutes(
        refresh: Boolean,
        showLoading: Boolean,
        statusOnFailure: Boolean,
    ) {
        val deviceAuth = try {
            refreshPersistedDeviceAuthState()
        } catch (error: DeviceIdentityStorageException) {
            uiState.value = uiState.value.copy(
                connectionRoutesLoading = false,
                connectionRoutesError = error.message,
                status = if (statusOnFailure) {
                    "Device identity unavailable: ${error.message}"
                } else {
                    uiState.value.status
                },
            )
            return
        }
        val connectionInput = deviceAuth.connectionBootstrapJson()
        val clientIdentityJson = deviceAuth.toClientIdentityJson()
        if (connectionInput.isBlank() || clientIdentityJson.isNullOrBlank()) {
            uiState.value = uiState.value.copy(
                connectionRoutesLoading = false,
                connectionRoutesError = "Enroll this device to inspect connection paths.",
            )
            return
        }

        if (showLoading) {
            uiState.value = uiState.value.copy(
                connectionRoutesLoading = true,
                connectionRoutesError = null,
            )
        }

        runCatching {
            withContext(Dispatchers.IO) {
                repository.getConnectionRouteSnapshot(
                    connectionInput = connectionInput,
                    serverCaPem = deviceAuth.serverCaPem?.takeIf { it.isNotBlank() },
                    clientIdentityJson = clientIdentityJson,
                    refresh = refresh,
                )
            }
        }
            .onSuccess { snapshot ->
                uiState.value = uiState.value.withConnectionRoutePollResult(
                    result = snapshot,
                    loadedAtUnixMs = System.currentTimeMillis(),
                )
            }
            .onFailure { error ->
                uiState.value = uiState.value.copy(
                    connectionRoutesLoading = false,
                    connectionRoutesError = error.message ?: "Failed to load connection paths",
                    status = if (statusOnFailure) {
                        "Error: ${error.message}"
                    } else {
                        uiState.value.status
                    },
                )
            }
    }

    private fun galleryImageItemFromEntry(entry: StoreIndexEntry): GalleryImageItem? {
        if (entry.entry_type != "key") {
            return null
        }
        val path = entry.path.trim().trim('/')
        if (path.isBlank()) {
            return null
        }
        val application = getApplication<Application>()
        val authority = "${application.packageName}.documents"
        return GalleryImageItem(
            documentUri = DocumentsContract.buildDocumentUri(authority, galleryFileDocumentId(path)),
            displayName = path.substringAfterLast('/'),
            remotePath = path,
            mimeType = entry.media?.mime_type ?: "image/*",
            createdAtUnixMs = entry.media?.taken_at_unix?.times(1000),
            width = entry.media?.width,
            height = entry.media?.height,
            thumbnailStatus = entry.media?.status,
            labels = entry.labels,
            labelsResolved = entry.labels_resolved,
        )
    }

    private fun resolveGalleryStoreSortOrder(sort: GallerySortOption): StoreIndexSortOrder {
        return when (sort) {
            GallerySortOption.CREATION_TIME -> StoreIndexSortOrder.CAPTURED_DESC
            GallerySortOption.NAME -> StoreIndexSortOrder.PATH_ASC
        }
    }

    private fun resolveGalleryPageCount(
        totalItemCount: Int,
        pageSize: Int,
    ): Int {
        if (totalItemCount <= 0) {
            return 0
        }
        return (totalItemCount + pageSize.coerceAtLeast(1) - 1) / pageSize.coerceAtLeast(1)
    }

    private fun galleryPrefixForPath(path: String): String? {
        val normalized = path.trim().trim('/')
        return normalized.takeIf { it.isNotBlank() }
    }

    private fun galleryFileDocumentId(path: String): String = "file:${path.trim('/')}"

    private fun pageIndexForGalleryEntry(
        index: Int,
        pageSize: Int,
    ): Int {
        return index / pageSize.coerceAtLeast(1)
    }

    private fun galleryEntryWithinPage(
        index: Int,
        pageSize: Int,
    ): Int {
        return index % pageSize.coerceAtLeast(1)
    }

    private fun nextGalleryRequestVersion(): Int {
        galleryRequestVersion += 1
        return galleryRequestVersion
    }

    private fun isCurrentGalleryRequest(requestVersion: Int): Boolean {
        return requestVersion == galleryRequestVersion
    }

    private fun nextRemotePrefixPickerRequestVersion(): Int {
        remotePrefixPickerRequestVersion += 1
        return remotePrefixPickerRequestVersion
    }

    private fun isCurrentRemotePrefixPickerRequest(requestVersion: Int): Boolean {
        return requestVersion == remotePrefixPickerRequestVersion
    }

}

private fun MainSection.isConnectionDiagnosticsSection(): Boolean {
    return this == MainSection.CONNECTIVITY || this == MainSection.REQUEST_TIMINGS
}
