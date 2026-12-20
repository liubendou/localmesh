package org.localmesh.android.service

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import org.localmesh.android.bridge.LocalMeshBridge
import org.localmesh.android.net.OfflineNetworkManager
import java.io.File

/**
 * Foreground Service keeping LocalMesh QUIC server, UDP LAN discovery, and embedded WebUI
 * alive during large transfers even when the screen turns off.
 */
class MeshForegroundService : Service() {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private lateinit var networkManager: OfflineNetworkManager

    override fun onCreate() {
        super.onCreate()
        networkManager = OfflineNetworkManager(this)
        createNotificationChannel()
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            stopSelf()
            return START_NOT_STICKY
        }

        val notification = buildNotification("LocalMesh 离线内网运行中（0 手机流量 · QUIC :7777）")
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC,
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }

        // Lock sockets to Wi-Fi/USB first so Rust QUIC never falls back to cellular data.
        networkManager.bindToOfflineLocalNetwork()

        scope.launch {
            val dataDir = File(filesDir, "localmesh-data").apply { mkdirs() }
            val receiveDir = File(getExternalFilesDir(null) ?: filesDir, "LocalMeshInbox").apply { mkdirs() }
            val shareDir = File(getExternalFilesDir(null) ?: filesDir, "LocalMeshShared").apply { mkdirs() }
            val deviceName = "${Build.MANUFACTURER}-${Build.MODEL}"

            LocalMeshBridge.startNode(
                deviceName = deviceName,
                dataDir = dataDir.absolutePath,
                receiveDir = receiveDir.absolutePath,
                shareDir = shareDir.absolutePath,
                quicPort = 7777,
                discoveryPort = 7778,
                webPort = 7788,
            )
        }

        return START_STICKY
    }

    override fun onDestroy() {
        LocalMeshBridge.nativeStopNode()
        networkManager.stopOfflineHotspot()
        networkManager.unbindLocalNetwork()
        scope.cancel()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "LocalMesh 离线传输服务",
                NotificationManager.IMPORTANCE_LOW,
            ).apply {
                description = "保持局域网/离线热点 QUIC 传输与发现后台运行，绝不消耗蜂窝流量"
            }
            val nm = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            nm.createNotificationChannel(channel)
        }
    }

    private fun buildNotification(text: String): Notification {
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle("LocalMesh 离线内网")
            .setContentText(text)
            .setSmallIcon(android.R.drawable.stat_sys_upload_done)
            .setOngoing(true)
            .build()
    }

    companion object {
        const val CHANNEL_ID = "localmesh_transfer_channel"
        const val NOTIFICATION_ID = 7701
        const val ACTION_STOP = "org.localmesh.android.STOP"

        fun start(context: Context) {
            val intent = Intent(context, MeshForegroundService::class.java)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }
    }
}
