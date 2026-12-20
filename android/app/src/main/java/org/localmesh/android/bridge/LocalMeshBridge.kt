package org.localmesh.android.bridge

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONArray
import org.json.JSONObject

data class NodeInfo(
    val deviceId: String,
    val shortId: String,
    val deviceName: String,
    val platform: String,
    val quicPort: Int,
    val webPort: Int,
    val pairingCode: String,
    val pairingTtlSecs: Long,
    val lanIps: List<String>,
)

data class PeerItem(
    val deviceId: String,
    val deviceName: String,
    val platform: String,
    val addr: String,
    val webPort: Int = 0,
    val isTrusted: Boolean = false,
)

data class TransferEventItem(
    val direction: String,
    val relativePath: String,
    val totalSize: Long,
    val bytesTransferred: Long,
    val skippedExisting: Boolean,
    val resumed: Boolean,
    val batched: Boolean,
    val p2pRelayedChunks: Long,
)

/**
 * JNI bridge into the Rust `mesh-ffi` library (`libmesh_ffi.so`).
 * All network operations inside Rust strictly reject non-local IPs.
 */
object LocalMeshBridge {
    init {
        System.loadLibrary("mesh_ffi")
    }

    @JvmStatic external fun nativeStartNode(
        deviceName: String,
        dataDir: String,
        receiveDir: String,
        shareDir: String,
        quicPort: Int,
        discoveryPort: Int,
        webPort: Int,
    ): String

    @JvmStatic external fun nativeStopNode(): String
    @JvmStatic external fun nativeGetInfo(): String
    @JvmStatic external fun nativeRotateCode(): String
    @JvmStatic external fun nativeGetPeers(): String
    @JvmStatic external fun nativeGetEvents(): String
    @JvmStatic external fun nativePairWith(addr: String, code: String): String
    @JvmStatic external fun nativeSendPath(addr: String, path: String): String
    @JvmStatic external fun nativeBroadcastPath(addrsCsv: String, path: String): String
    @JvmStatic external fun nativeListRemoteShared(addr: String): String
    @JvmStatic external fun nativePullRemoteFile(addr: String, relativePath: String, destDir: String): String

    suspend fun startNode(
        deviceName: String,
        dataDir: String,
        receiveDir: String,
        shareDir: String = "",
        quicPort: Int = 7777,
        discoveryPort: Int = 7778,
        webPort: Int = 7788,
    ): Result<NodeInfo> = withContext(Dispatchers.IO) {
        parseNodeInfo(nativeStartNode(deviceName, dataDir, receiveDir, shareDir, quicPort, discoveryPort, webPort))
    }

    suspend fun getInfo(): Result<NodeInfo> = withContext(Dispatchers.IO) {
        parseNodeInfo(nativeGetInfo())
    }

    suspend fun rotateCode(): Result<String> = withContext(Dispatchers.IO) {
        runCatching {
            val root = JSONObject(nativeRotateCode())
            if (!root.optBoolean("ok")) error(root.optString("error", "rotate failed"))
            root.getJSONObject("data").getString("pairing_code")
        }
    }

    suspend fun getPeers(): Result<Pair<List<PeerItem>, List<PeerItem>>> = withContext(Dispatchers.IO) {
        runCatching {
            val root = JSONObject(nativeGetPeers())
            if (!root.optBoolean("ok")) error(root.optString("error", "peers failed"))
            val data = root.getJSONObject("data")

            val discovered = mutableListOf<PeerItem>()
            val discArr = data.optJSONArray("discovered") ?: JSONArray()
            for (i in 0 until discArr.length()) {
                val p = discArr.getJSONObject(i)
                discovered += PeerItem(
                    deviceId = p.getString("device_id"),
                    deviceName = p.getString("device_name"),
                    platform = p.getString("platform"),
                    addr = "${p.getString("source_ip")}:${p.getInt("quic_port")}",
                    webPort = p.optInt("web_port", 0),
                    isTrusted = false,
                )
            }

            val trusted = mutableListOf<PeerItem>()
            val trustArr = data.optJSONArray("trusted") ?: JSONArray()
            for (i in 0 until trustArr.length()) {
                val p = trustArr.getJSONObject(i)
                trusted += PeerItem(
                    deviceId = p.getString("device_id"),
                    deviceName = p.getString("device_name"),
                    platform = p.getString("platform"),
                    addr = p.optString("last_addr", ""),
                    isTrusted = true,
                )
            }
            discovered to trusted
        }
    }

    suspend fun getEvents(): Result<List<TransferEventItem>> = withContext(Dispatchers.IO) {
        runCatching {
            val root = JSONObject(nativeGetEvents())
            if (!root.optBoolean("ok")) error(root.optString("error", "events failed"))
            val arr = root.getJSONObject("data").optJSONArray("events") ?: JSONArray()
            buildList {
                for (i in 0 until arr.length()) {
                    val ev = arr.getJSONObject(i)
                    add(
                        TransferEventItem(
                            direction = ev.getString("direction"),
                            relativePath = ev.getString("relative_path"),
                            totalSize = ev.getLong("total_size"),
                            bytesTransferred = ev.getLong("bytes_transferred"),
                            skippedExisting = ev.optBoolean("skipped_existing", false),
                            resumed = ev.optBoolean("resumed", false),
                            batched = ev.optBoolean("batched", false),
                            p2pRelayedChunks = ev.optLong("p2p_relayed_chunks", 0L),
                        )
                    )
                }
            }
        }
    }

    suspend fun pairWith(addr: String, code: String): Result<String> = withContext(Dispatchers.IO) {
        runCatching {
            val root = JSONObject(nativePairWith(addr, code))
            if (!root.optBoolean("ok")) error(root.optString("error", "pair failed"))
            val p = root.getJSONObject("data")
            "已配对 ${p.getString("device_name")} (${p.getString("platform")})"
        }
    }

    suspend fun broadcastOrSend(addrs: List<String>, path: String): Result<String> = withContext(Dispatchers.IO) {
        runCatching {
            val raw = if (addrs.size <= 1) {
                nativeSendPath(addrs.first(), path)
            } else {
                nativeBroadcastPath(addrs.joinToString(","), path)
            }
            val root = JSONObject(raw)
            if (!root.optBoolean("ok")) error(root.optString("error", "transfer failed"))
            if (addrs.size <= 1) {
                val arr = root.getJSONArray("data")
                "发送完成，共 ${arr.length()} 个文件（BLAKE3 校验通过）"
            } else {
                val rep = root.getJSONObject("data")
                val relayed = rep.optLong("p2p_relayed_chunks", 0L)
                val uploaded = rep.optLong("source_bytes_uploaded", 0L)
                val delivered = rep.optLong("total_logical_bytes", 0L)
                "1对${rep.getInt("peer_count")} 群发完成 · 逻辑交付 ${delivered / 1024} KiB · 本机上传 ${uploaded / 1024} KiB · P2P 接力 $relayed 分片"
            }
        }
    }

    private fun parseNodeInfo(raw: String): Result<NodeInfo> = runCatching {
        val root = JSONObject(raw)
        if (!root.optBoolean("ok")) error(root.optString("error", "node error"))
        val d = root.getJSONObject("data")
        val ipsArr = d.optJSONArray("lan_ips") ?: JSONArray()
        val ips = List(ipsArr.length()) { ipsArr.getString(it) }
        NodeInfo(
            deviceId = d.getString("device_id"),
            shortId = d.getString("short_id"),
            deviceName = d.getString("device_name"),
            platform = d.getString("platform"),
            quicPort = d.getInt("quic_port"),
            webPort = d.getInt("web_port"),
            pairingCode = d.getString("pairing_code"),
            pairingTtlSecs = d.getLong("pairing_ttl_secs"),
            lanIps = ips,
        )
    }
}
