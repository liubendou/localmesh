package org.localmesh.android.net

import android.annotation.SuppressLint
import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.net.wifi.WifiManager
import android.os.Build
import android.os.Handler
import android.os.Looper
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

data class OfflineHotspotInfo(
    val ssid: String,
    val passphrase: String,
    val wifiQrPayload: String,
)

/**
 * Enforces two hard guarantees on Android:
 * 1. ZERO CELLULAR DATA: binds the app process strictly to a local Wi-Fi / Ethernet / USB network
 *    WITHOUT requesting NET_CAPABILITY_INTERNET, preventing Android from silently routing offline
 *    LAN traffic over 4G/5G cellular data.
 * 2. ROUTERLESS OFFLINE MESH: launches Android's native `startLocalOnlyHotspot()` 5GHz local AP
 *    so nearby Linux/Windows/Android devices can join with zero router and zero cellular usage.
 */
class OfflineNetworkManager(context: Context) {
    private val appContext = context.applicationContext
    private val connectivityManager =
        appContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager
    private val wifiManager =
        appContext.getSystemService(Context.WIFI_SERVICE) as WifiManager

    private var activeCallback: ConnectivityManager.NetworkCallback? = null
    private var hotspotReservation: WifiManager.LocalOnlyHotspotReservation? = null

    private val _boundToLocalNetwork = MutableStateFlow(false)
    val boundToLocalNetwork: StateFlow<Boolean> = _boundToLocalNetwork.asStateFlow()

    private val _boundTransportLabel = MutableStateFlow("未锁定本地网卡（等待连接 Wi-Fi / USB）")
    val boundTransportLabel: StateFlow<String> = _boundTransportLabel.asStateFlow()

    private val _hotspotInfo = MutableStateFlow<OfflineHotspotInfo?>(null)
    val hotspotInfo: StateFlow<OfflineHotspotInfo?> = _hotspotInfo.asStateFlow()

    /**
     * Binds all process sockets (including Rust QUIC & HTTP sockets) to a non-cellular local link.
     */
    fun bindToOfflineLocalNetwork() {
        unbindLocalNetwork()

        val request = NetworkRequest.Builder()
            .addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
            .addTransportType(NetworkCapabilities.TRANSPORT_ETHERNET)
            // Crucial: remove NET_CAPABILITY_INTERNET so offline routers & LocalOnlyHotspots match!
            .removeCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            .build()

        val callback = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                val bound = connectivityManager.bindProcessToNetwork(network)
                val caps = connectivityManager.getNetworkCapabilities(network)
                val label = when {
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) == true ->
                        "已锁死有线/USB 网卡（0 流量）"
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true ->
                        "已锁死纯本地 Wi-Fi 网卡（0 流量）"
                    else -> "已锁死局域网接口（0 流量）"
                }
                _boundToLocalNetwork.value = bound
                _boundTransportLabel.value = if (bound) label else "网卡绑定失败"
            }

            override fun onLost(network: Network) {
                connectivityManager.bindProcessToNetwork(null)
                _boundToLocalNetwork.value = false
                _boundTransportLabel.value = "本地 Wi-Fi/USB 断开，等待重连（拒绝切 4G/5G）"
            }
        }
        activeCallback = callback
        connectivityManager.requestNetwork(request, callback)
    }

    fun unbindLocalNetwork() {
        activeCallback?.let {
            runCatching { connectivityManager.unregisterNetworkCallback(it) }
        }
        activeCallback = null
        connectivityManager.bindProcessToNetwork(null)
        _boundToLocalNetwork.value = false
    }

    /**
     * Starts a pure Local-Only 5GHz Wi-Fi Hotspot (consumes 0 bytes of mobile data).
     * Requires NEARBY_WIFI_DEVICES (API 33+) or ACCESS_FINE_LOCATION (API 26-32).
     */
    @SuppressLint("MissingPermission")
    fun startOfflineHotspot(
        onStarted: (OfflineHotspotInfo) -> Unit,
        onError: (String) -> Unit,
    ) {
        stopOfflineHotspot()
        try {
            wifiManager.startLocalOnlyHotspot(
                object : WifiManager.LocalOnlyHotspotCallback() {
                    override fun onStarted(reservation: WifiManager.LocalOnlyHotspotReservation) {
                        hotspotReservation = reservation
                        val (ssid, pass) = extractCredentials(reservation)
                        val qr = "WIFI:T:WPA;S:${escapeQr(ssid)};P:${escapeQr(pass)};;"
                        val info = OfflineHotspotInfo(ssid = ssid, passphrase = pass, wifiQrPayload = qr)
                        _hotspotInfo.value = info
                        onStarted(info)
                    }

                    override fun onStopped() {
                        hotspotReservation = null
                        _hotspotInfo.value = null
                    }

                    override fun onFailed(reason: Int) {
                        hotspotReservation = null
                        _hotspotInfo.value = null
                        onError("离线热点启动失败 (code=$reason)，请确认已关闭系统普通热点并授予附近 Wi-Fi 权限")
                    }
                },
                Handler(Looper.getMainLooper()),
            )
        } catch (e: SecurityException) {
            onError("缺少权限：请授予附近 Wi-Fi 设备权限（Android 13+）或位置权限（Android 12 及以下）")
        } catch (e: Exception) {
            onError("启动离线热点异常: ${e.message}")
        }
    }

    fun stopOfflineHotspot() {
        hotspotReservation?.close()
        hotspotReservation = null
        _hotspotInfo.value = null
    }

    @Suppress("DEPRECATION")
    private fun extractCredentials(
        reservation: WifiManager.LocalOnlyHotspotReservation
    ): Pair<String, String> {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
            val cfg = reservation.softApConfiguration
            val ssid = cfg.ssid ?: "LocalMesh-AP"
            val pass = cfg.passphrase ?: ""
            ssid to pass
        } else {
            val cfg = reservation.wifiConfiguration
            val ssid = cfg?.SSID ?: "LocalMesh-AP"
            val pass = cfg?.preSharedKey ?: ""
            ssid to pass
        }
    }

    private fun escapeQr(raw: String): String =
        raw.replace("\\", "\\\\")
            .replace(";", "\\;")
            .replace(",", "\\,")
            .replace(":", "\\:")
}
