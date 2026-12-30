package com.nbtremote.connector.tunnel

import java.nio.ByteBuffer
import java.nio.ByteOrder

object FrameProtocol {
    const val VERSION: Byte = 0x01
    const val HEADER_SIZE = 10

    const val DEFAULT_INITIAL_WINDOW: Int = 64 * 1024
    const val MAX_DATA_PAYLOAD: Int = 16 * 1024
    const val MAX_FRAME_PAYLOAD: Int = 64 * 1024

    const val TYPE_OPEN: Byte = 0x01
    const val TYPE_OPEN_OK: Byte = 0x02
    const val TYPE_DATA: Byte = 0x03
    const val TYPE_WINDOW_UPDATE: Byte = 0x04
    const val TYPE_CLOSE: Byte = 0x05
    const val TYPE_PING: Byte = 0x06
    const val TYPE_PONG: Byte = 0x07
    const val TYPE_EOF: Byte = 0x08
    const val TYPE_LOG_REQUEST: Byte = 0x09

    const val CLOSE_NORMAL: Byte = 0x00
    const val CLOSE_LOOPBACK_REFUSED: Byte = 0x01
    const val CLOSE_IO_ERROR: Byte = 0x02
    const val CLOSE_LIMIT_REACHED: Byte = 0x03
    const val CLOSE_PROTOCOL_ERROR: Byte = 0x04

    class Frame(
        val version: Byte,
        val type: Byte,
        val streamId: Int,
        val payload: ByteArray
    )

    fun encode(type: Byte, streamId: Int, payload: ByteArray = ByteArray(0)): ByteArray {
        require(payload.size <= MAX_FRAME_PAYLOAD) { "Payload too large: ${payload.size}" }
        val buf = ByteBuffer.allocate(HEADER_SIZE + payload.size).order(ByteOrder.BIG_ENDIAN)
        buf.put(VERSION)
        buf.put(type)
        buf.putInt(streamId)
        buf.putInt(payload.size)
        if (payload.isNotEmpty()) {
            buf.put(payload)
        }
        return buf.array()
    }

    fun decode(raw: ByteArray): Frame {
        require(raw.size >= HEADER_SIZE) { "Frame shorter than header: ${raw.size}" }
        val buf = ByteBuffer.wrap(raw).order(ByteOrder.BIG_ENDIAN)
        val version = buf.get()
        require(version == VERSION) { "Unsupported protocol version: $version" }
        val type = buf.get()
        val streamId = buf.getInt()
        val payloadLen = buf.getInt()
        require(payloadLen in 0..MAX_FRAME_PAYLOAD) { "Invalid payload length: $payloadLen" }
        require(raw.size - HEADER_SIZE == payloadLen) {
            "Length mismatch: header=$payloadLen actual=${raw.size - HEADER_SIZE}"
        }
        val payload = if (payloadLen > 0) raw.copyOfRange(HEADER_SIZE, raw.size) else ByteArray(0)
        return Frame(version, type, streamId, payload)
    }

    fun encodeInt(value: Int): ByteArray =
        ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN).putInt(value).array()

    fun decodeInt(payload: ByteArray): Int {
        require(payload.size == 4) { "Expected 4-byte integer payload, got ${payload.size}" }
        return ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN).int
    }

    fun closeFrame(streamId: Int, reason: Byte): ByteArray =
        encode(TYPE_CLOSE, streamId, byteArrayOf(reason))

    fun openOkFrame(streamId: Int, initialWindow: Int = DEFAULT_INITIAL_WINDOW): ByteArray =
        encode(TYPE_OPEN_OK, streamId, encodeInt(initialWindow))

    fun windowUpdateFrame(streamId: Int, delta: Int): ByteArray =
        encode(TYPE_WINDOW_UPDATE, streamId, encodeInt(delta))
}
