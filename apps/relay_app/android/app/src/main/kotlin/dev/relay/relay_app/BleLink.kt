package dev.relay.relay_app

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothDevice
import android.bluetooth.le.AdvertiseCallback
import android.bluetooth.le.AdvertiseData
import android.bluetooth.le.AdvertiseSettings
import android.bluetooth.le.ScanCallback
import android.bluetooth.le.ScanFilter
import android.bluetooth.le.ScanResult
import android.bluetooth.le.ScanSettings
import android.os.ParcelUuid
import android.util.Log
import java.util.UUID
import kotlin.concurrent.thread

/**
 * BLE link adapter: radio access only, no decisions. Advertises the bytes the
 * core gives it, reports every beacon it hears, and opens L2CAP channels the
 * core asks for. Sockets are piped to the core like RFCOMM. Needs API 29+.
 * Balanced scan: low-latency scanning starves L2CAP transfers of radio time.
 * ponytail: fixed scan mode while the app is open; battery duty cycling later.
 */
@SuppressLint("MissingPermission") // MainActivity requests SCAN/ADVERTISE/CONNECT
class BleLink(private val adapter: BluetoothAdapter) {
    companion object {
        val SERVICE: ParcelUuid = ParcelUuid(UUID.fromString("8f1d5a52-6c3e-4b7a-9d2f-1e4c7b9a0d65"))
        private const val TAG = "RelayBle"
    }

    private val devices = mutableMapOf<String, BluetoothDevice>()

    /** Opens the L2CAP server (accepted sockets go to the core); returns its PSM. */
    fun listen(): Int {
        val server = adapter.listenUsingInsecureL2capChannel()
        thread(name = "l2cap-server", isDaemon = true) {
            while (true) {
                val s = server.accept()
                thread(name = "l2cap-conn") { RfcommSpike.handle(s) }
            }
        }
        return server.psm
    }

    fun advertise(beacon: ByteArray) {
        val settings = AdvertiseSettings.Builder()
            .setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_LOW_LATENCY)
            .setConnectable(true) // L2CAP dials the advertised address; non-connectable adverts use an unreachable one
            .build()
        val data = AdvertiseData.Builder().addServiceData(SERVICE, beacon).build()
        adapter.bluetoothLeAdvertiser.startAdvertising(settings, data, object : AdvertiseCallback() {
            override fun onStartFailure(code: Int) = Log.w(TAG, "advertise failed: $code").let { }
        })
    }

    fun scan(onBeacon: (addr: String, beacon: ByteArray) -> Unit) {
        val filter = ScanFilter.Builder().setServiceData(SERVICE, ByteArray(0)).build()
        val settings = ScanSettings.Builder().setScanMode(ScanSettings.SCAN_MODE_BALANCED).build()
        adapter.bluetoothLeScanner.startScan(listOf(filter), settings, object : ScanCallback() {
            override fun onScanResult(type: Int, r: ScanResult) {
                val beacon = r.scanRecord?.getServiceData(SERVICE) ?: return
                synchronized(devices) { devices[r.device.address] = r.device }
                onBeacon(r.device.address, beacon)
            }
        })
    }

    /** Opens an L2CAP channel to a scanned device; returns the loopback port for the core. */
    fun dial(addr: String, psm: Int): Int {
        val d = synchronized(devices) { devices[addr] } ?: error("unknown device $addr")
        val s = d.createInsecureL2capChannel(psm)
        s.connect()
        return RfcommSpike.bridgeOut(s, addr)
    }
}
