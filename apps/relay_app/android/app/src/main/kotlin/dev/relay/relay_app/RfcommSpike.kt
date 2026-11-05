package dev.relay.relay_app

import android.annotation.SuppressLint
import android.bluetooth.BluetoothAdapter
import android.bluetooth.BluetoothSocket
import android.util.Log
import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.UUID
import kotlin.concurrent.thread

/**
 * Bluetooth Classic RFCOMM link adapter. Each accepted socket is piped, byte
 * for byte, to the local Relay node at 127.0.0.1:[NODE_PORT], so the core's
 * Noise session runs over Bluetooth unchanged. The adapter never reads or
 * decrypts content (libp2p Noise runs end to end through it).
 * ponytail: localhost hop until flutter_rust_bridge hands streams to the
 * in-app core directly.
 */
object RfcommSpike {
    val SERVICE_UUID: UUID = UUID.fromString("8f1d5a52-6c3e-4b7a-9d2f-1e4c7b9a0d63")
    private const val TAG = "RelayRfcomm"
    const val NODE_PORT = 47001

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

    /**
     * Client side: connect to a peer's Relay RFCOMM service and expose it on a
     * one-shot loopback port. Returns the port; the core dials 127.0.0.1:port
     * as initiator, so its Noise session runs over Bluetooth unchanged.
     */
    @SuppressLint("MissingPermission")
    fun dial(adapter: BluetoothAdapter, mac: String): Int {
        adapter.cancelDiscovery() // discovery slows connects
        val bt = adapter.getRemoteDevice(mac.uppercase())
            .createInsecureRfcommSocketToServiceRecord(SERVICE_UUID)
        bt.connect()
        return bridgeOut(bt, mac)
    }

    /** Exposes an already-connected Bluetooth socket (RFCOMM or L2CAP) on a one-shot loopback port. */
    fun bridgeOut(bt: BluetoothSocket, mac: String): Int {
        val listener = ServerSocket(0, 1, InetAddress.getByName("127.0.0.1")) // IPv4: getLoopbackAddress() can be ::1 on Android
        listener.soTimeout = 10_000
        thread(name = "rfcomm-dial") {
            val local = try {
                listener.accept()
            } catch (e: IOException) {
                runCatching { bt.close() }
                null
            } finally {
                runCatching { listener.close() }
            }
            if (local != null) pipe(bt, local, mac)
        }
        return listener.localPort
    }

    private fun pipe(socket: BluetoothSocket, node: Socket, peer: String) {
        val closeBoth = { runCatching { socket.close() }; runCatching { node.close() } }
        thread(name = "rfcomm-up") {
            runCatching { socket.inputStream.copyTo(node.outputStream) }
            closeBoth()
        }
        // L2CAP CoC rejects/drops writes larger than the link's max packet
        // size (it differs per phone), so never write more than that at once.
        val max = socket.maxTransmitPacketSize.takeIf { it > 0 } ?: 8192
        runCatching {
            val buf = ByteArray(8192)
            val out = socket.outputStream
            while (true) {
                val n = node.inputStream.read(buf)
                if (n < 0) break
                var off = 0
                while (off < n) {
                    val len = minOf(max, n - off)
                    out.write(buf, off, len)
                    off += len
                }
                out.flush()
            }
        }
        closeBoth()
        Log.i(TAG, "$peer: closed")
    }

    @SuppressLint("MissingPermission")
    /** Pipes an accepted Bluetooth socket (RFCOMM or L2CAP) to the local node. */
    fun handle(socket: BluetoothSocket) {
        val node = try {
            Socket("127.0.0.1", NODE_PORT)
        } catch (e: IOException) {
            null
        }
        if (node == null) {
            runCatching { socket.close() } // node not running yet
            return
        }
        val peer = socket.remoteDevice.address
        Log.i(TAG, "$peer: bridged to local node")
        pipe(socket, node, peer)
    }
}
