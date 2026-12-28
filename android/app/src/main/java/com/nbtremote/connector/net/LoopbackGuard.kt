package com.nbtremote.connector.net

import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.Socket

/**
 * HARD SECURITY INVARIANT:
 * This app must ONLY ever connect to 127.0.0.1:<configuredPort> (NBTApps).
 * It can never act as a proxy to any other IP address.
 */
object LoopbackGuard {
    private val LOOPBACK: InetAddress = InetAddress.getByAddress(byteArrayOf(127, 0, 0, 1))

    fun validatePort(port: Int): Int {
        require(port in 1..65535) { "Nieprawidłowy port: $port" }
        return port
    }

    fun selfTest(port: Int, timeoutMs: Int = 1500): Boolean {
        val validPort = validatePort(port)
        return try {
            Socket().use { socket ->
                socket.connect(InetSocketAddress(LOOPBACK, validPort), timeoutMs)
            }
            true
        } catch (_: Exception) {
            false
        }
    }

    fun openLoopback(port: Int, connectTimeoutMs: Int = 5000): Socket {
        val validPort = validatePort(port)
        val socket = Socket()
        socket.tcpNoDelay = true
        socket.connect(InetSocketAddress(LOOPBACK, validPort), connectTimeoutMs)
        return socket
    }
}
