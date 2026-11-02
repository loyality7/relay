package dev.relay.relay_app

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothSocket
import android.util.Log
import java.io.BufferedInputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.util.UUID
import kotlin.concurrent.thread

/**
 * Phase 0 spike: Bluetooth Classic RFCOMM server speaking relay_core framing
 * (4-byte big-endian length + payload), replying "ok" to every frame.
 * Moves into the Rust core's transport layer once the bridge exists.
 */
object RfcommSpike {
    val SERVICE_UUID: UUID = UUID.fromString("8f1d5a52-6c3e-4b7a-9d2f-1e4c7b9a0d63")
    private const val MAX_FRAME = 128 * 1024 // must match relay_core::frame::MAX_FRAME
    private const val TAG = "RelayRfcomm"

    @SuppressLint("MissingPermission") // caller checks BLUETOOTH_CONNECT
    fun serve(adapter: BluetoothAdapter) {
        // Insecure = no OS pairing/bonding. Mesh peers are strangers; Relay's own
        // handshake and end-to-end encryption provide security, not the radio link.
        val server = adapter.listenUsingInsecureRfcommWithServiceRecord("Relay", SERVICE_UUID)
        Log.i(TAG, "listening on RFCOMM $SERVICE_UUID")
        while (true) {
            val socket = server.accept()
            thread(name = "rfcomm-conn") { handle(socket) }
        }
    }

    @SuppressLint("MissingPermission")
    private fun handle(socket: BluetoothSocket) = socket.use {
        val peer = it.remoteDevice.address
        Log.i(TAG, "connected: $peer")
        val input = DataInputStream(BufferedInputStream(it.inputStream))
        val output = DataOutputStream(it.outputStream)
        try {
            while (true) {
                val len = input.readInt()
                // Length comes from an untrusted peer: check before allocating.
                if (len !in 0..MAX_FRAME) throw IllegalStateException("frame too large: $len")
                val buf = ByteArray(len)
                input.readFully(buf)
                if (len <= 1024) Log.i(TAG, "$peer: ${String(buf)}")
                output.writeInt(2)
                output.write("ok".toByteArray())
                output.flush()
            }
        } catch (e: EOFException) {
            Log.i(TAG, "closed: $peer")
        } catch (e: Exception) {
            Log.w(TAG, "connection ended: $peer: $e")
        }
    }
}
