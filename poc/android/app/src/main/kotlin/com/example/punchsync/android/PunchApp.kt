package com.example.punchsync.android

import android.app.Activity
import android.app.Application
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import android.os.Bundle
import com.example.punchsync.AdaptiveStrategy
import com.example.punchsync.AuthManager
import com.example.punchsync.ExecutorTaskScheduler
import com.example.punchsync.HttpSyncApi
import com.example.punchsync.PunchStore
import com.example.punchsync.SseChangeListener
import com.example.punchsync.SyncCoordinator
import com.example.punchsync.SyncEngine
import com.example.punchsync.SyncMetrics
import com.example.punchsync.SyncTrigger

/**
 * Composition root: the only place that knows the concrete adapters (framework SQLite, Keystore
 * tokens, HTTP, WorkManager, connectivity, battery, lifecycle). Everything below it depends on ports.
 *
 * Foreground: SyncCoordinator + AdaptiveStrategy, with a Server-Sent Events stream for change hints.
 * Background / after process death: WorkManager (PunchSyncWorker). Both call the same engine; its
 * lock serialises them in-process and the server is idempotent across processes.
 */
class PunchApp : Application() {
    lateinit var store: PunchStore
    lateinit var auth: AuthManager
    lateinit var engine: SyncEngine
    lateinit var coordinator: SyncCoordinator
    val metrics = SyncMetrics()
    private lateinit var notifications: SseChangeListener
    private var startedActivities = 0

    override fun onCreate() {
        super.onCreate()
        val api = HttpSyncApi(API_BASE_URL)
        store = PunchStore(AndroidSqlDriver(this, "punch.db"))
        auth = AuthManager(api, KeystoreTokenStore(this))
        engine = SyncEngine(store, store, api, auth, observer = metrics)
        coordinator = SyncCoordinator({ cancel, trigger -> engine.syncOnce(cancel, trigger) }, AdaptiveStrategy(),
            ExecutorTaskScheduler(), store::diagnostics, observer = metrics)
        coordinator.start()
        notifications = SseChangeListener(API_BASE_URL, auth, coordinator::trigger)
        PunchSyncWorker.schedulePeriodic(this)
        PunchSyncWorker.requestNow(this) // drains anything left by a previous process or a reboot
        getSystemService(ConnectivityManager::class.java).registerDefaultNetworkCallback(
            object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    coordinator.trigger(SyncTrigger.ConnectivityRegained)
                    PunchSyncWorker.requestNow(this@PunchApp)
                }
                override fun onLost(network: Network) = coordinator.trigger(SyncTrigger.ConnectivityLost)
            },
        )
        val battery = object : BroadcastReceiver() {
            override fun onReceive(context: Context, intent: Intent) = coordinator.trigger(
                if (intent.action == Intent.ACTION_BATTERY_LOW) SyncTrigger.BatteryLow else SyncTrigger.BatteryOk)
        }
        val batteryEvents = IntentFilter().apply { addAction(Intent.ACTION_BATTERY_LOW); addAction(Intent.ACTION_BATTERY_OKAY) }
        if (Build.VERSION.SDK_INT >= 33) registerReceiver(battery, batteryEvents, Context.RECEIVER_NOT_EXPORTED)
        else registerReceiver(battery, batteryEvents)
        registerActivityLifecycleCallbacks(object : ActivityLifecycleCallbacks {
            override fun onActivityStarted(activity: Activity) {
                if (startedActivities++ == 0) { coordinator.trigger(SyncTrigger.AppForegrounded); notifications.start() }
            }
            override fun onActivityStopped(activity: Activity) {
                if (--startedActivities == 0) { coordinator.trigger(SyncTrigger.AppBackgrounded); notifications.stop() }
            }
            override fun onActivityCreated(activity: Activity, savedInstanceState: Bundle?) = Unit
            override fun onActivityResumed(activity: Activity) = Unit
            override fun onActivityPaused(activity: Activity) = Unit
            override fun onActivitySaveInstanceState(activity: Activity, outState: Bundle) = Unit
            override fun onActivityDestroyed(activity: Activity) = Unit
        })
    }

    /** Punch screen entry point. Durable before it returns; upload happens asynchronously. */
    fun punch(employeeId: String, type: String): String =
        store.recordPunch(employeeId, type).also {
            coordinator.trigger(SyncTrigger.PunchRecorded)
            PunchSyncWorker.requestNow(this) // survives if the process dies before the coordinator runs
        }

    /** "Sync now" button. */
    fun syncNow() = coordinator.trigger(SyncTrigger.Manual)

    companion object {
        const val API_BASE_URL = "https://punch-api.invalid" // per build flavor; HTTPS only
    }
}
