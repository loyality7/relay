package dev.relay.relay_app

import android.Manifest
import android.bluetooth.BluetoothManager
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import io.flutter.embedding.android.FlutterActivity
import kotlin.concurrent.thread

class MainActivity : FlutterActivity() {
    private var rfcommStarted = false

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        if (Build.VERSION.SDK_INT >= 31 &&
            checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) != PackageManager.PERMISSION_GRANTED
        ) {
            requestPermissions(arrayOf(Manifest.permission.BLUETOOTH_CONNECT), 1)
        } else {
            startRfcomm()
        }
    }

    override fun onRequestPermissionsResult(code: Int, permissions: Array<String>, results: IntArray) {
        super.onRequestPermissionsResult(code, permissions, results)
        if (results.firstOrNull() == PackageManager.PERMISSION_GRANTED) startRfcomm()
    }

    private fun startRfcomm() {
        if (rfcommStarted) return
        rfcommStarted = true
        val adapter = getSystemService(BluetoothManager::class.java).adapter ?: return
        thread(name = "rfcomm-server", isDaemon = true) { RfcommSpike.serve(adapter) }
    }
}
