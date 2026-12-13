package com.example.punchsync.android

import android.app.Application
import android.net.ConnectivityManager
import android.net.Network
import com.example.punchsync.AuthManager
import com.example.punchsync.HttpSyncApi
import com.example.punchsync.PunchStore
import com.example.punchsync.SyncEngine

/** Wires the shared engine to Android: framework SQLite, Keystore tokens, WorkManager, connectivity. */
class PunchApp : Application() {
    lateinit var store: PunchStore
    lateinit var auth: AuthManager
    lateinit var engine: SyncEngine

    override fun onCreate() {
        super.onCreate()
        val api = HttpSyncApi(API_BASE_URL)
        store = PunchStore(AndroidSqlDriver(this, "punch.db"))
        auth = AuthManager(api, KeystoreTokenStore(this))
        engine = SyncEngine(store, api, auth)
        PunchSyncWorker.schedulePeriodic(this)
        PunchSyncWorker.requestNow(this) // drains anything left by a previous process or a reboot
        getSystemService(ConnectivityManager::class.java).registerDefaultNetworkCallback(
            object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) = PunchSyncWorker.requestNow(this@PunchApp)
            },
        )
    }

    /** Punch screen entry point. Durable before it returns; upload happens asynchronously. */
    fun punch(employeeId: String, type: String): String =
        store.recordPunch(employeeId, type).also { PunchSyncWorker.requestNow(this) }

    companion object {
        const val API_BASE_URL = "https://punch-api.invalid" // per build flavor; HTTPS only
    }
}
