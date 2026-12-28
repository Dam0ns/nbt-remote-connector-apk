package com.nbtremote.connector.tunnel

/**
 * Thread-safe per-stream flow-control credit window.
 * Blocks sender threads while credit is zero so slow Bluetooth (~30-100 KB/s)
 * cannot cause unbounded buffering in phone RAM.
 */
class SendWindow(initialCredit: Int) {
    private val lock = Object()
    private var available: Long = initialCredit.toLong().coerceAtLeast(0L)
    private var closed: Boolean = false

    fun acquire(maxBytes: Int): Int {
        if (maxBytes <= 0) return 0
        synchronized(lock) {
            while (available <= 0L && !closed) {
                lock.wait()
            }
            if (closed) return -1
            val granted = minOf(available, maxBytes.toLong()).toInt()
            available -= granted
            return granted
        }
    }

    fun add(delta: Int) {
        if (delta <= 0) return
        synchronized(lock) {
            available += delta.toLong()
            lock.notifyAll()
        }
    }

    fun close() {
        synchronized(lock) {
            closed = true
            lock.notifyAll()
        }
    }
}
