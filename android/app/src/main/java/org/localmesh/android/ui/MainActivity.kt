package org.localmesh.android.ui

import android.Manifest
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.provider.OpenableColumns
import androidx.activity.ComponentActivity
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.*
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.*
import androidx.compose.runtime.*
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.localmesh.android.bridge.LocalMeshBridge
import org.localmesh.android.bridge.NodeInfo
import org.localmesh.android.bridge.PeerItem
import org.localmesh.android.bridge.TransferEventItem
import org.localmesh.android.net.OfflineNetworkManager
import org.localmesh.android.service.MeshForegroundService
import java.io.File

private val BgDark = Color(0xFF070B16)
private val CardDark = Color(0xFF10192E)
private val AccentBlue = Color(0xFF38BDF8)
private val OkGreen = Color(0xFF34D399)
private val MutedText = Color(0xFF93A4C3)

class MainActivity : ComponentActivity() {
    private lateinit var networkManager: OfflineNetworkManager

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        networkManager = OfflineNetworkManager(this)
        MeshForegroundService.start(this)

        setContent {
            MaterialTheme(
                colorScheme = darkColorScheme(
                    background = BgDark,
                    surface = CardDark,
                    primary = AccentBlue,
                    secondary = OkGreen,
                )
            ) {
                LocalMeshAppScreen(networkManager = networkManager)
            }
        }
    }

    override fun onDestroy() {
        networkManager.stopOfflineHotspot()
        super.onDestroy()
    }
}

@Composable
private fun LocalMeshAppScreen(networkManager: OfflineNetworkManager) {
    val context = LocalContext.current
    val scope = rememberCoroutineScope()

    var selectedTab by remember { mutableIntStateOf(0) }
    var nodeInfo by remember { mutableStateOf<NodeInfo?>(null) }
    var discovered by remember { mutableStateOf<List<PeerItem>>(emptyList()) }
    var trusted by remember { mutableStateOf<List<PeerItem>>(emptyList()) }
    var events by remember { mutableStateOf<List<TransferEventItem>>(emptyList()) }
    var statusMsg by remember { mutableStateOf("正在启动离线 QUIC 引擎...") }

    val hotspotInfo by networkManager.hotspotInfo.collectAsState()
    val netLabel by networkManager.boundTransportLabel.collectAsState()

    val permLauncher = rememberLauncherForActivityResult(
        ActivityResultContracts.RequestMultiplePermissions()
    ) { _ ->
        networkManager.startOfflineHotspot(
            onStarted = { statusMsg = "纯本地 5GHz 热点已开启（0 蜂窝流量）" },
            onError = { statusMsg = it },
        )
    }

    LaunchedEffect(Unit) {
        networkManager.bindToOfflineLocalNetwork()
        while (true) {
            LocalMeshBridge.getInfo().onSuccess { nodeInfo = it }
            LocalMeshBridge.getPeers().onSuccess { (d, t) ->
                discovered = d
                trusted = t
            }
            LocalMeshBridge.getEvents().onSuccess { events = it }
            delay(2500)
        }
    }

    Scaffold(
        containerColor = BgDark,
        bottomBar = {
            NavigationBar(containerColor = CardDark) {
                val labels = listOf("内网雷达", "群发传文件", "离线热点", "传输记录")
                labels.forEachIndexed { idx, label ->
                    NavigationBarItem(
                        selected = selectedTab == idx,
                        onClick = { selectedTab = idx },
                        label = { Text(label, fontSize = 12.sp) },
                        icon = { Text(listOf("◎", "⇄", "⚯", "☰")[idx], fontSize = 18.sp) },
                    )
                }
            }
        }
    ) { padding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(padding)
                .padding(14.dp)
        ) {
            // Header
            Row(
                modifier = Modifier.fillMaxWidth(),
                horizontalArrangement = Arrangement.SpaceBetween,
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Column {
                    Text("LocalMesh", fontSize = 22.sp, fontWeight = FontWeight.Bold, color = Color.White)
                    Text(netLabel, fontSize = 12.sp, color = OkGreen)
                }
                Surface(
                    color = OkGreen.copy(alpha = 0.15f),
                    shape = RoundedCornerShape(999.dp),
                ) {
                    Text(
                        "0 流量 · 无限传输",
                        color = OkGreen,
                        fontSize = 11.sp,
                        fontWeight = FontWeight.SemiBold,
                        modifier = Modifier.padding(horizontal = 10.dp, vertical = 4.dp),
                    )
                }
            }

            if (statusMsg.isNotBlank()) {
                Spacer(Modifier.height(8.dp))
                Text(statusMsg, fontSize = 12.sp, color = AccentBlue)
            }

            Spacer(Modifier.height(12.dp))

            when (selectedTab) {
                0 -> RadarTab(
                    nodeInfo = nodeInfo,
                    discovered = discovered,
                    trusted = trusted,
                    onRotateCode = {
                        scope.launch {
                            LocalMeshBridge.rotateCode().onSuccess {
                                statusMsg = "配对码已刷新：$it"
                            }
                        }
                    },
                    onPair = { addr, code ->
                        scope.launch {
                            statusMsg = "正在建立本地 TLS 1.3 配对..."
                            LocalMeshBridge.pairWith(addr, code)
                                .onSuccess { statusMsg = it }
                                .onFailure { statusMsg = "配对失败：${it.message}" }
                        }
                    },
                )

                1 -> SendAndSwarmTab(
                    peers = (discovered + trusted).distinctBy { it.addr }.filter { it.addr.isNotBlank() },
                    onSendUris = { addrs, uris ->
                        scope.launch {
                            statusMsg = "准备向 ${addrs.size} 台设备高速发送 ${uris.size} 个文件..."
                            val staged = stageUrisToLocalFolder(context, uris)
                            LocalMeshBridge.broadcastOrSend(addrs, staged.absolutePath)
                                .onSuccess { statusMsg = it }
                                .onFailure { statusMsg = "发送失败：${it.message}" }
                            staged.deleteRecursively()
                        }
                    },
                )

                2 -> HotspotTab(
                    hotspotInfo = hotspotInfo,
                    nodeInfo = nodeInfo,
                    onStartHotspot = {
                        val perms = buildList {
                            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                                add(Manifest.permission.NEARBY_WIFI_DEVICES)
                                add(Manifest.permission.POST_NOTIFICATIONS)
                            } else {
                                add(Manifest.permission.ACCESS_FINE_LOCATION)
                            }
                        }.toTypedArray()
                        permLauncher.launch(perms)
                    },
                    onStopHotspot = {
                        networkManager.stopOfflineHotspot()
                        statusMsg = "已关闭本地离线热点"
                    },
                )

                3 -> EventsTab(events = events, nodeInfo = nodeInfo)
            }
        }
    }
}

@Composable
private fun RadarTab(
    nodeInfo: NodeInfo?,
    discovered: List<PeerItem>,
    trusted: List<PeerItem>,
    onRotateCode: () -> Unit,
    onPair: (String, String) -> Unit,
) {
    var pairAddr by remember { mutableStateOf("") }
    var pairCode by remember { mutableStateOf("") }

    LazyColumn(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        item {
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(14.dp)) {
                Column(Modifier.padding(14.dp)) {
                    Row(Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Text("本机节点与配对码", color = AccentBlue, fontWeight = FontWeight.SemiBold)
                        TextButton(onClick = onRotateCode) { Text("刷新") }
                    }
                    Text(
                        nodeInfo?.pairingCode ?: "------",
                        fontSize = 30.sp,
                        fontWeight = FontWeight.ExtraBold,
                        fontFamily = FontFamily.Monospace,
                        color = OkGreen,
                        letterSpacing = 6.sp,
                    )
                    Text(
                        "设备 ID: ${nodeInfo?.shortId ?: "..."} · WebUI: ${
                            nodeInfo?.lanIps?.firstOrNull()?.let { "http://$it:${nodeInfo.webPort}/" } ?: "等待局域网 IP"
                        }",
                        fontSize = 12.sp,
                        color = MutedText,
                    )
                }
            }
        }

        item {
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(14.dp)) {
                Column(Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("手动配对局域网设备", color = AccentBlue, fontWeight = FontWeight.SemiBold)
                    OutlinedTextField(
                        value = pairAddr,
                        onValueChange = { pairAddr = it },
                        label = { Text("局域网地址 (例如 192.168.1.10:7777)") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    OutlinedTextField(
                        value = pairCode,
                        onValueChange = { pairCode = it },
                        label = { Text("对方 6 位配对码") },
                        singleLine = true,
                        modifier = Modifier.fillMaxWidth(),
                    )
                    Button(
                        onClick = { onPair(pairAddr, pairCode) },
                        enabled = pairAddr.isNotBlank() && pairCode.length == 6,
                        modifier = Modifier.fillMaxWidth(),
                    ) {
                        Text("加入永久信任圈")
                    }
                }
            }
        }

        item { Text("局域网在线节点 (${discovered.size})", color = MutedText, fontSize = 13.sp) }
        items(discovered) { peer ->
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(12.dp)) {
                Row(
                    Modifier.fillMaxWidth().padding(12.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column {
                        Text("${peer.deviceName} (${peer.platform})", color = Color.White, fontWeight = FontWeight.Medium)
                        Text(peer.addr, color = MutedText, fontSize = 12.sp, fontFamily = FontFamily.Monospace)
                    }
                    OutlinedButton(onClick = { pairAddr = peer.addr }) { Text("填入配对") }
                }
            }
        }

        item { Text("信任圈已配对设备 (${trusted.size})", color = MutedText, fontSize = 13.sp) }
        items(trusted) { peer ->
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(12.dp)) {
                Row(
                    Modifier.fillMaxWidth().padding(12.dp),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column {
                        Text("${peer.deviceName} (${peer.platform})", color = Color.White)
                        Text(peer.addr.ifBlank { peer.deviceId.take(12) }, color = MutedText, fontSize = 12.sp)
                    }
                    Text("已互信", color = OkGreen, fontSize = 12.sp, fontWeight = FontWeight.SemiBold)
                }
            }
        }
    }
}

@Composable
private fun SendAndSwarmTab(
    peers: List<PeerItem>,
    onSendUris: (List<String>, List<Uri>) -> Unit,
) {
    val selectedAddrs = remember { mutableStateMapOf<String, Boolean>() }
    var extraAddr by remember { mutableStateOf("") }

    val picker = rememberLauncherForActivityResult(
        ActivityResultContracts.OpenMultipleDocuments()
    ) { uris ->
        if (uris.isNotEmpty()) {
            val targets = buildList {
                selectedAddrs.filterValues { it }.keys.forEach { add(it) }
                extraAddr.split(",").map { it.trim() }.filter { it.isNotBlank() }.forEach { add(it) }
            }.distinct()
            if (targets.isNotEmpty()) {
                onSendUris(targets, uris)
            }
        }
    }

    LazyColumn(verticalArrangement = Arrangement.spacedBy(10.dp)) {
        item {
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(14.dp)) {
                Column(Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                    Text("QUIC 多流发送 & 1 对 N P2P 接力群发", color = AccentBlue, fontWeight = FontWeight.SemiBold)
                    Text(
                        "勾选 1 台设备启用多并发 QUIC + 小文件合包；勾选 2 台及以上自动启用 1 对 N P2P 接力，手机只上传一遍，其余设备内网互传补齐！",
                        color = MutedText,
                        fontSize = 12.sp,
                    )
                    OutlinedTextField(
                        value = extraAddr,
                        onValueChange = { extraAddr = it },
                        label = { Text("手动目标地址（多个用逗号分隔）") },
                        modifier = Modifier.fillMaxWidth(),
                    )
                }
            }
        }

        items(peers) { peer ->
            val checked = selectedAddrs[peer.addr] == true
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(12.dp)) {
                Row(
                    Modifier.fillMaxWidth().padding(10.dp),
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Checkbox(
                        checked = checked,
                        onCheckedChange = { selectedAddrs[peer.addr] = it },
                    )
                    Column {
                        Text("${peer.deviceName} (${peer.platform})", color = Color.White)
                        Text(peer.addr, color = MutedText, fontSize = 12.sp, fontFamily = FontFamily.Monospace)
                    }
                }
            }
        }

        item {
            Button(
                onClick = { picker.launch(arrayOf("*/*")) },
                modifier = Modifier.fillMaxWidth().height(50.dp),
            ) {
                Text("选择任意大小文件并立即发送 / 群发", fontWeight = FontWeight.Bold)
            }
        }
    }
}

@Composable
private fun HotspotTab(
    hotspotInfo: org.localmesh.android.net.OfflineHotspotInfo?,
    nodeInfo: NodeInfo?,
    onStartHotspot: () -> Unit,
    onStopHotspot: () -> Unit,
) {
    Column(verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(14.dp)) {
            Column(Modifier.padding(16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text("无路由器一键离线 5GHz 自组网", color = AccentBlue, fontWeight = FontWeight.Bold)
                Text(
                    "调用 Android 原生 LocalOnlyHotspot API 创建纯本地局域网热点：不共享蜂窝网络，0 流量消耗，支持 Linux / Windows / 其他 Android 同时连入极速互传。",
                    color = MutedText,
                    fontSize = 12.sp,
                )
                if (hotspotInfo == null) {
                    Button(onClick = onStartHotspot, modifier = Modifier.fillMaxWidth()) {
                        Text("开启纯本地离线热点（0 流量）")
                    }
                } else {
                    Box(
                        modifier = Modifier
                            .fillMaxWidth()
                            .background(BgDark, RoundedCornerShape(10.dp))
                            .padding(12.dp)
                    ) {
                        Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
                            Text("热点名称 (SSID): ${hotspotInfo.ssid}", color = OkGreen, fontFamily = FontFamily.Monospace)
                            Text("热点密码: ${hotspotInfo.passphrase}", color = Color.White, fontFamily = FontFamily.Monospace)
                            Text("本机配对码: ${nodeInfo?.pairingCode ?: "------"}", color = AccentBlue, fontFamily = FontFamily.Monospace)
                            Text("Wi-Fi 二维码串: ${hotspotInfo.wifiQrPayload}", color = MutedText, fontSize = 11.sp)
                        }
                    }
                    OutlinedButton(onClick = onStopHotspot, modifier = Modifier.fillMaxWidth()) {
                        Text("关闭离线热点")
                    }
                }
            }
        }
    }
}

@Composable
private fun EventsTab(events: List<TransferEventItem>, nodeInfo: NodeInfo?) {
    LazyColumn(verticalArrangement = Arrangement.spacedBy(8.dp)) {
        item {
            Text(
                "本机内嵌离线 WebUI: ${nodeInfo?.lanIps?.firstOrNull()?.let { "http://$it:${nodeInfo.webPort}/" } ?: "http://127.0.0.1:7788/"}",
                color = AccentBlue,
                fontSize = 12.sp,
            )
        }
        if (events.isEmpty()) {
            item { Text("暂无传输记录", color = MutedText) }
        }
        items(events) { ev ->
            Card(colors = CardDefaults.cardColors(containerColor = CardDark), shape = RoundedCornerShape(10.dp)) {
                Column(Modifier.padding(12.dp)) {
                    Text("[${ev.direction}] ${ev.relativePath}", color = Color.White, fontFamily = FontFamily.Monospace, fontSize = 13.sp)
                    val flags = buildList {
                        if (ev.skippedExisting) add("秒传")
                        if (ev.resumed) add("断点续传")
                        if (ev.batched) add("小文件合包")
                        if (ev.p2pRelayedChunks > 0) add("P2P接力 ${ev.p2pRelayedChunks} 块")
                    }.joinToString(" · ")
                    Text(
                        "${ev.bytesTransferred / 1024} / ${ev.totalSize / 1024} KiB" + if (flags.isNotEmpty()) " · $flags" else "",
                        color = OkGreen,
                        fontSize = 12.sp,
                    )
                }
            }
        }
    }
}

private suspend fun stageUrisToLocalFolder(
    context: android.content.Context,
    uris: List<Uri>,
): File = withContext(Dispatchers.IO) {
    val stageDir = File(context.cacheDir, "send_stage_${System.currentTimeMillis()}").apply { mkdirs() }
    for ((idx, uri) in uris.withIndex()) {
        val displayName = queryDisplayName(context, uri) ?: "file_$idx.bin"
        val safeName = displayName.replace('/', '_').replace('\\', '_')
        val outFile = File(stageDir, safeName)
        context.contentResolver.openInputStream(uri)?.use { input ->
            outFile.outputStream().use { output -> input.copyTo(output, bufferSize = 256 * 1024) }
        }
    }
    stageDir
}

private fun queryDisplayName(context: android.content.Context, uri: Uri): String? {
    return context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
        if (c.moveToFirst()) c.getString(0) else null
    }
}
