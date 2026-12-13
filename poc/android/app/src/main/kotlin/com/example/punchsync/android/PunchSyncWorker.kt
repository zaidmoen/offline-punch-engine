package com.example.punchsync.android

import android.content.Context
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.Worker
import androidx.work.WorkerParameters
import com.example.punchsync.SyncOutcome
import java.util.concurrent.TimeUnit

/**
 * Background safety net. The in-process SyncCoordinator handles foreground scheduling; WorkManager
 * covers process death, reboot and background, where Android does not guarantee exact timing.
 * WorkManager persists requests across process death and reboot, waits for
 * connectivity (NetworkType.CONNECTED) and applies exponential backoff on Result.retry().
 * Unique work names keep at most one queued sync; the server is idempotent if two overlap.
 */
class PunchSyncWorker(ctx: Context, params: WorkerParameters) : Worker(ctx, params) {
    override fun doWork(): Result = when ((applicationContext as PunchApp).engine.syncOnce()) {
        SyncOutcome.UpToDate -> Result.success()
        is SyncOutcome.RetryLater -> Result.retry()
        is SyncOutcome.ReauthRequired -> Result.failure() // supervisor re-enrolls; outbox is kept
        SyncOutcome.Cancelled -> Result.retry()            // stopped between steps; nothing half-applied
    }

    companion object {
        private val online = Constraints.Builder().setRequiredNetworkType(NetworkType.CONNECTED).build()

        /** After every punch, on connectivity regained, and from the manual "Sync now" button. */
        fun requestNow(context: Context) {
            val request = OneTimeWorkRequestBuilder<PunchSyncWorker>()
                .setConstraints(online)
                .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, 10, TimeUnit.SECONDS)
                .build()
            WorkManager.getInstance(context).enqueueUniqueWork("punch-sync-now", ExistingWorkPolicy.KEEP, request)
        }

        /** Safety net for anything missed; Android's minimum periodic interval is 15 minutes. */
        fun schedulePeriodic(context: Context) {
            val request = PeriodicWorkRequestBuilder<PunchSyncWorker>(15, TimeUnit.MINUTES).setConstraints(online).build()
            WorkManager.getInstance(context)
                .enqueueUniquePeriodicWork("punch-sync-periodic", ExistingPeriodicWorkPolicy.KEEP, request)
        }
    }
}
