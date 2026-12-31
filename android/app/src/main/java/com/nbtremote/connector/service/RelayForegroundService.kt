package com.nbtremote.connector.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import android.os.PowerManager
import androidx.core.app.NotificationCompat
import com.nbtremote.connector.R
import com.nbtremote.connector.data.RelayConfig
import com.nbtremote.connector.log.LogRecorder
import com.nbtremote.connector.net.NetworkSelector
import com.nbtremote.connector.tunnel.TunnelSession
import com.nbtremote.connector.ui.MainActivity
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

class RelayForegroundService : Service() {
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var wakeLock: PowerManager.WakeLock? = null
    private var wakeLockJob: Job? = null
    private var session: TunnelSession? = null
    private var logRecorder: LogRecorder? = null

    override fun onCreate() {
        super.onCreate()
        createNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        when (intent?.action) {
            ACTION_STOP -> {
                session?.stop("Rozłączono")
                stopSelfClean()
                return START_NOT_STICKY
            }
            ACTION_START -> {
                val url = intent.getStringExtra(EXTRA_URL).orEmpty()
                val token = intent.getStringExtra(EXTRA_TOKEN).orEmpty()
                val port = intent.getIntExtra(EXTRA_PORT, 2222)
                if (url.isBlank() || token.isBlank()) {
                    stopSelfClean()
                    return START_NOT_STICKY
                }
                startForegroundSafe("Łączenie z serwerem…")
                acquireWakeLock()

                if (logRecorder == null) {
                    logRecorder = LogRecorder(applicationContext)
                }
                logRecorder?.start()

                session?.stop()
                serviceScope.launch {
                    val selector = NetworkSelector(this@RelayForegroundService)
                    val netSel = selector.selectInternetNetwork()
                    val tunnel = TunnelSession(
                        appContext = applicationContext,
                        config = RelayConfig(url, token, port),
                        networkSelection = netSel,
                        onStatusChanged = { status -> updateNotification(status) },
                        onFinished = { stopSelfClean() }
                    )
                    session = tunnel
                    tunnel.start()
                }
            }
        }
        return START_NOT_STICKY
    }

    override fun onDestroy() {
        logRecorder?.stop()
        logRecorder = null
        session?.stop()
        session = null
        releaseWakeLock()
        serviceScope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startForegroundSafe(status: String) {
        val notification = buildNotification(status)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun updateNotification(status: String) {
        val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        nm.notify(NOTIFICATION_ID, buildNotification(status))
    }

    private fun buildNotification(status: String): Notification {
        val openIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        val stopIntent = PendingIntent.getService(
            this,
            1,
            Intent(this, RelayForegroundService::class.java).setAction(ACTION_STOP),
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_sys_data_bluetooth)
            .setContentTitle(getString(R.string.app_name))
            .setContentText(status)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setContentIntent(openIntent)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Rozłącz", stopIntent)
            .build()
    }

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "Sesja NBT Remote",
                NotificationManager.IMPORTANCE_LOW
            )
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.createNotificationChannel(channel)
        }
    }

    private fun acquireWakeLock() {
        if (wakeLockJob?.isActive == true) return
        val pm = getSystemService(Context.POWER_SERVICE) as PowerManager
        val lock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "NbtRemote::TunnelWakeLock").apply {
            setReferenceCounted(false)
            acquire(WAKE_LOCK_MS)
        }
        wakeLock = lock
        // Renewed for as long as the session lasts, however long that is. If this process hangs, the lock runs out by itself.
        wakeLockJob = serviceScope.launch {
            while (isActive) {
                delay(WAKE_LOCK_RENEW_MS)
                synchronized(lock) { if (isActive) lock.acquire(WAKE_LOCK_MS) }
            }
        }
    }

    private fun releaseWakeLock() {
        wakeLockJob?.cancel()
        wakeLockJob = null
        wakeLock?.let { lock ->
            synchronized(lock) { runCatching { if (lock.isHeld) lock.release() } }
        }
        wakeLock = null
    }

    private fun stopSelfClean() {
        logRecorder?.stop()
        releaseWakeLock()
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    companion object {
        const val ACTION_START = "com.nbtremote.connector.START"
        const val ACTION_STOP = "com.nbtremote.connector.STOP"
        const val EXTRA_URL = "url"
        const val EXTRA_TOKEN = "token"
        const val EXTRA_PORT = "port"

        private const val CHANNEL_ID = "nbt_relay_channel"
        private const val NOTIFICATION_ID = 1001
        private const val WAKE_LOCK_MS = 15L * 60L * 1000L
        private const val WAKE_LOCK_RENEW_MS = 5L * 60L * 1000L

        fun start(context: Context, config: RelayConfig) {
            val intent = Intent(context, RelayForegroundService::class.java).apply {
                action = ACTION_START
                putExtra(EXTRA_URL, config.serverUrl)
                putExtra(EXTRA_TOKEN, config.token)
                putExtra(EXTRA_PORT, config.localPort)
            }
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            val intent = Intent(context, RelayForegroundService::class.java).setAction(ACTION_STOP)
            context.startService(intent)
        }
    }
}
