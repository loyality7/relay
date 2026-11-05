package dev.relay.relay_app

import android.Manifest
import android.bluetooth.BluetoothManager
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodChannel
import kotlin.concurrent.thread

class MainActivity : FlutterActivity() {
    private var rfcommStarted = false
    private var multicastLock: android.net.wifi.WifiManager.MulticastLock? = null
    private var ble: BleLink? = null
    private val bleReady = mutableListOf<() -> Unit>() // calls waiting on permission grant

    private fun granted() = Build.VERSION.SDK_INT < 31 ||
        checkSelfPermission(Manifest.permission.BLUETOOTH_SCAN) == PackageManager.PERMISSION_GRANTED

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        // Android drops Wi-Fi multicast (mDNS) without this lock. Kept in a
        // field: an unreferenced lock is garbage-collected, which releases it.
        multicastLock = getSystemService(android.net.wifi.WifiManager::class.java)
            .createMulticastLock("relay-discovery").apply { setReferenceCounted(false); acquire() }
        val perms = if (Build.VERSION.SDK_INT >= 31) arrayOf(
            Manifest.permission.BLUETOOTH_CONNECT,
            Manifest.permission.BLUETOOTH_SCAN,
            Manifest.permission.BLUETOOTH_ADVERTISE,
        ) else emptyArray()
        val missing = perms.filter { checkSelfPermission(it) != PackageManager.PERMISSION_GRANTED }
        if (missing.isNotEmpty()) requestPermissions(missing.toTypedArray(), 1) else startRfcomm()
    }

    override fun configureFlutterEngine(engine: FlutterEngine) {
        super.configureFlutterEngine(engine)
        registerBle(engine)
        MethodChannel(engine.dartExecutor.binaryMessenger, "relay/bt").setMethodCallHandler { call, result ->
            if (call.method != "dial") return@setMethodCallHandler result.notImplemented()
            val mac = call.arguments as String
            val adapter = getSystemService(BluetoothManager::class.java).adapter
                ?: return@setMethodCallHandler result.error("bt", "no Bluetooth adapter", null)
            thread(name = "rfcomm-connect") {
                val port = runCatching { RfcommSpike.dial(adapter, mac) }
                runOnUiThread {
                    port.fold({ result.success(it) }, { result.error("bt", "$mac: ${it.message}", null) })
                }
            }
        }
    }

    /** "relay/ble": thin radio access for the core's BLE discovery (see BleLink). */
    private fun registerBle(engine: FlutterEngine) {
        val channel = MethodChannel(engine.dartExecutor.binaryMessenger, "relay/ble")
        channel.setMethodCallHandler { call, result ->
            val adapter = getSystemService(BluetoothManager::class.java).adapter
            if (adapter == null || Build.VERSION.SDK_INT < 29) {
                return@setMethodCallHandler result.error("ble", "BLE L2CAP needs Android 10+", null)
            }
            val link = ble ?: BleLink(adapter).also { ble = it }
            val run: () -> Unit = {
                when (call.method) {
                    "start" -> runCatching {
                        // listen first: the advert carries the PSM
                        link.listen()
                    }.fold({ result.success(it) }, { result.error("ble", it.message, null) })
                    "advertise" -> {
                        link.advertise(call.arguments as ByteArray)
                        link.scan { addr, beacon ->
                            runOnUiThread { channel.invokeMethod("beacon", mapOf("addr" to addr, "beacon" to beacon)) }
                        }
                        result.success(null)
                    }
                    "dial" -> {
                        val addr = call.argument<String>("addr")!!
                        val psm = call.argument<Int>("psm")!!
                        thread(name = "l2cap-dial") {
                            val port = runCatching { link.dial(addr, psm) }
                            runOnUiThread { port.fold({ result.success(it) }, { result.error("ble", "$addr: ${it.message}", null) }) }
                        }
                    }
                    else -> result.notImplemented()
                }
            }
            if (granted()) run() else bleReady.add(run)
        }
    }

    override fun onRequestPermissionsResult(code: Int, permissions: Array<String>, results: IntArray) {
        super.onRequestPermissionsResult(code, permissions, results)
        if (results.isNotEmpty() && results.all { it == PackageManager.PERMISSION_GRANTED }) {
            startRfcomm()
            bleReady.forEach { it() }
            bleReady.clear()
        }
    }

    private fun startRfcomm() {
        if (rfcommStarted) return
        rfcommStarted = true
        val adapter = getSystemService(BluetoothManager::class.java).adapter ?: return
        thread(name = "rfcomm-server", isDaemon = true) { RfcommSpike.serve(adapter) }
    }
}
