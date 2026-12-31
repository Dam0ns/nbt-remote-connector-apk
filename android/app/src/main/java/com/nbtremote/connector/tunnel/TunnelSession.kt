package com.nbtremote.connector.tunnel

import android.content.Context
import com.nbtremote.connector.data.RelayConfig
import com.nbtremote.connector.log.LogCollector
import com.nbtremote.connector.net.LoopbackGuard
import com.nbtremote.connector.net.NetworkSelector
import com.nbtremote.connector.service.RelayStateHolder
import com.nbtremote.connector.service.SessionPhase
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import okhttp3.Dns
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import okio.ByteString
import okio.ByteString.Companion.toByteString
import org.json.JSONObject
import java.io.IOException
import java.net.InetAddress
import java.net.Socket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

class TunnelSession(
    private val appContext: Context,
    private val config: RelayConfig,
    private val networkSelection: NetworkSelector.Selection,
    private val onStatusChanged: (String) -> Unit,
    private val onFinished: (String?) -> Unit
) {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val streams = ConcurrentHashMap<Int, StreamContext>()
    private val bytesUp = AtomicLong(0L)
    private val bytesDown = AtomicLong(0L)
    private val lastActivityMs = AtomicLong(System.currentTimeMillis())
    private val closed = AtomicBoolean(false)

    @Volatile
    private var webSocket: WebSocket? = null
    private var idleWatchdogJob: Job? = null
    private var pingJob: Job? = null

    private class StreamContext(
        val id: Int,
        val socket: Socket?,
        val sendWindow: SendWindow = SendWindow(FrameProtocol.DEFAULT_INITIAL_WINDOW),
        val localEof: AtomicBoolean = AtomicBoolean(false),
        val remoteEof: AtomicBoolean = AtomicBoolean(false),
        val closed: AtomicBoolean = AtomicBoolean(false)
    )

    fun start() {
        val wsUrl = buildPhoneWsUrl(config.serverUrl)
        if (wsUrl == null) {
            finishWithError("Nieprawidłowy adres serwera (tylko wss://...)")
            return
        }

        val clientBuilder = OkHttpClient.Builder()
            .connectTimeout(15, TimeUnit.SECONDS)
            .readTimeout(0, TimeUnit.MILLISECONDS) // WebSocket manages pings manually
            .pingInterval(25, TimeUnit.SECONDS)

        // Bind external WebSocket strictly to the selected internet network (e.g. LTE/5G),
        // bypassing car Wi-Fi without internet. Loopback 127.0.0.1 is unaffected.
        networkSelection.network?.let { net ->
            clientBuilder.socketFactory(net.socketFactory)
            // The name must be looked up on the same network: the car's Wi-Fi has no internet, so no DNS either.
            clientBuilder.dns(object : Dns {
                override fun lookup(hostname: String): List<InetAddress> = net.getAllByName(hostname).toList()
            })
        }

        val request = Request.Builder()
            .url(wsUrl)
            .header("Authorization", "Bearer ${config.token}")
            .build()

        RelayStateHolder.update {
            it.copy(
                phase = SessionPhase.CONNECTING,
                statusText = "Łączenie z serwerem…",
                networkLabel = networkSelection.label,
                errorMessage = null
            )
        }
        onStatusChanged("Łączenie z serwerem…")

        webSocket = clientBuilder.build().newWebSocket(request, Listener())
        startWatchdogs()
    }

    fun stop(reason: String = "Rozłączono") {
        if (!closed.compareAndSet(false, true)) return
        idleWatchdogJob?.cancel()
        pingJob?.cancel()
        closeAllStreams()
        runCatching { webSocket?.close(1000, "user_disconnect") }
        webSocket = null
        scope.cancel()
        runCatching { networkSelection.release() }
        RelayStateHolder.reset(reason)
        onFinished(null)
    }

    private fun finishWithError(message: String) {
        if (!closed.compareAndSet(false, true)) return
        idleWatchdogJob?.cancel()
        pingJob?.cancel()
        closeAllStreams()
        runCatching { webSocket?.cancel() }
        webSocket = null
        scope.cancel()
        runCatching { networkSelection.release() }
        RelayStateHolder.update {
            it.copy(
                phase = SessionPhase.ERROR,
                sessionCode = null,
                statusText = "Błąd połączenia",
                activeStreams = 0,
                errorMessage = message
            )
        }
        onFinished(message)
    }

    private fun startWatchdogs() {
        idleWatchdogJob = scope.launch {
            while (isActive) {
                delay(30_000L)
                val idleMs = System.currentTimeMillis() - lastActivityMs.get()
                if (streams.isEmpty() && idleMs >= IDLE_TIMEOUT_MS) {
                    stop("Rozłączono automatycznie (30 min bezczynności)")
                    return@launch
                }
            }
        }
        pingJob = scope.launch {
            while (isActive) {
                delay(25_000L)
                val ws = webSocket ?: continue
                ws.send(FrameProtocol.encode(FrameProtocol.TYPE_PING, 0).toByteString())
            }
        }
    }

    private inner class Listener : WebSocketListener() {
        override fun onMessage(webSocket: WebSocket, text: String) {
            lastActivityMs.set(System.currentTimeMillis())
            try {
                val obj = JSONObject(text)
                when (obj.optString("type")) {
                    "session" -> {
                        val code = obj.optString("code")
                        LogCollector.log("Tunnel", "session issued code=${formatCode(code)} net=${networkSelection.label}")
                        RelayStateHolder.update {
                            it.copy(
                                phase = SessionPhase.WAITING_FOR_PC,
                                sessionCode = code,
                                statusText = "Oczekiwanie na połączenie PC…"
                            )
                        }
                        onStatusChanged("Kod: ${formatCode(code)} — oczekiwanie na PC")
                    }
                    "paired" -> {
                        LogCollector.log("Tunnel", "paired with PC client")
                        RelayStateHolder.update {
                            it.copy(
                                phase = SessionPhase.PAIRED,
                                statusText = "Połączono z PC"
                            )
                        }
                        onStatusChanged("Połączono z PC")
                    }
                    "expired" -> {
                        finishWithError("Kod sesji wygasł (5 min). Kliknij Połącz, aby wygenerować nowy.")
                    }
                    "error" -> {
                        val msg = obj.optString("message", "Błąd serwera relay")
                        finishWithError(msg)
                    }
                }
            } catch (e: Exception) {
                finishWithError("Nieprawidłowa odpowiedź serwera: ${e.message}")
            }
        }

        override fun onMessage(webSocket: WebSocket, bytes: ByteString) {
            val frame = try {
                FrameProtocol.decode(bytes.toByteArray())
            } catch (e: Exception) {
                finishWithError("Błąd protokołu: ${e.message}")
                return
            }

            // PING and PONG only keep the link up. Counted as activity, they would hold a forgotten session open for ever.
            if (frame.type != FrameProtocol.TYPE_PING && frame.type != FrameProtocol.TYPE_PONG) {
                lastActivityMs.set(System.currentTimeMillis())
            }

            when (frame.type) {
                FrameProtocol.TYPE_PING -> {
                    webSocket.send(FrameProtocol.encode(FrameProtocol.TYPE_PONG, 0).toByteString())
                }
                FrameProtocol.TYPE_PONG -> Unit
                FrameProtocol.TYPE_OPEN -> {
                    scope.launch { openStream(webSocket, frame.streamId) }
                }
                FrameProtocol.TYPE_LOG_REQUEST -> {
                    val mode = frame.payload.toString(Charsets.UTF_8)
                    scope.launch { sendLogsStream(webSocket, frame.streamId, mode) }
                }
                FrameProtocol.TYPE_WINDOW_UPDATE -> {
                    val delta = runCatching { FrameProtocol.decodeInt(frame.payload) }.getOrNull() ?: return
                    streams[frame.streamId]?.sendWindow?.add(delta)
                }
                FrameProtocol.TYPE_DATA -> {
                    val stream = streams[frame.streamId] ?: return
                    val sock = stream.socket ?: return
                    if (frame.payload.isNotEmpty()) {
                        try {
                            val out = sock.getOutputStream()
                            out.write(frame.payload)
                            out.flush()
                            val down = bytesDown.addAndGet(frame.payload.size.toLong())
                            updateTransferStats(down = down)
                            // Send WINDOW_UPDATE ONLY after data is flushed to local loopback socket.
                            webSocket.send(
                                FrameProtocol.windowUpdateFrame(frame.streamId, frame.payload.size).toByteString()
                            )
                        } catch (_: IOException) {
                            webSocket.send(
                                FrameProtocol.closeFrame(frame.streamId, FrameProtocol.CLOSE_IO_ERROR).toByteString()
                            )
                            closeStream(stream)
                        }
                    }
                }
                FrameProtocol.TYPE_EOF -> {
                    val stream = streams[frame.streamId] ?: return
                    stream.socket?.let { sock -> runCatching { sock.shutdownOutput() } }
                    stream.remoteEof.set(true)
                    if (stream.localEof.get()) {
                        webSocket.send(
                            FrameProtocol.closeFrame(frame.streamId, FrameProtocol.CLOSE_NORMAL).toByteString()
                        )
                        closeStream(stream)
                    }
                }
                FrameProtocol.TYPE_CLOSE -> {
                    streams[frame.streamId]?.let { closeStream(it) }
                }
            }
        }

        override fun onFailure(webSocket: WebSocket, t: Throwable, response: Response?) {
            if (closed.get()) return
            val detail = when (response?.code) {
                401 -> "Nieprawidłowy server token (401)."
                429 -> "Zbyt wiele prób (429). Spróbuj za chwilę."
                else -> t.message ?: "Utacono połączenie z serwerem."
            }
            LogCollector.log("Tunnel", "failure: $detail")
            Thread { LogCollector.saveDropSnapshot(appContext, "ws_failure_${response?.code ?: "net"}") }.start()
            finishWithError(detail)
        }

        override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
            if (!closed.get()) {
                LogCollector.log("Tunnel", "closed unexpectedly code=$code reason=$reason")
                Thread { LogCollector.saveDropSnapshot(appContext, "ws_closed_$code") }.start()
                stop("Sesja zakończona przez drugą stronę")
            }
        }
    }

    private fun openStream(ws: WebSocket, streamId: Int) {
        val socket = try {
            LoopbackGuard.openLoopback(config.localPort)
        } catch (_: IOException) {
            ws.send(
                FrameProtocol.closeFrame(streamId, FrameProtocol.CLOSE_LOOPBACK_REFUSED).toByteString()
            )
            return
        }

        val ctx = StreamContext(streamId, socket)
        streams[streamId] = ctx
        updateActiveStreams()

        ws.send(FrameProtocol.openOkFrame(streamId, FrameProtocol.DEFAULT_INITIAL_WINDOW).toByteString())

        val buffer = ByteArray(FrameProtocol.MAX_DATA_PAYLOAD)
        try {
            val input = socket.getInputStream()
            while (scope.isActive && !ctx.closed.get()) {
                val allowed = ctx.sendWindow.acquire(buffer.size)
                if (allowed <= 0) break

                val read = input.read(buffer, 0, allowed)
                if (read == -1) {
                    ctx.sendWindow.add(allowed)
                    ws.send(FrameProtocol.encode(FrameProtocol.TYPE_EOF, streamId).toByteString())
                    ctx.localEof.set(true)
                    if (ctx.remoteEof.get()) {
                        ws.send(
                            FrameProtocol.closeFrame(streamId, FrameProtocol.CLOSE_NORMAL).toByteString()
                        )
                        closeStream(ctx)
                    }
                    break
                }
                if (read < allowed) {
                    ctx.sendWindow.add(allowed - read)
                }
                if (read > 0) {
                    val payload = buffer.copyOfRange(0, read)
                    ws.send(FrameProtocol.encode(FrameProtocol.TYPE_DATA, streamId, payload).toByteString())
                    val up = bytesUp.addAndGet(read.toLong())
                    lastActivityMs.set(System.currentTimeMillis())
                    updateTransferStats(up = up)
                }
            }
        } catch (_: CancellationException) {
            // shutting down
        } catch (_: IOException) {
            if (!ctx.closed.get()) {
                ws.send(FrameProtocol.closeFrame(streamId, FrameProtocol.CLOSE_IO_ERROR).toByteString())
            }
        } finally {
            if (ctx.remoteEof.get() || !ctx.localEof.get()) {
                closeStream(ctx)
            }
        }
    }

    private fun sendLogsStream(ws: WebSocket, streamId: Int, mode: String) {
        LogCollector.log("Logs", "PC requested logs (stream=#$streamId, mode=$mode)")
        val ctx = StreamContext(streamId, socket = null)
        streams[streamId] = ctx
        try {
            val gzBytes = LogCollector.collectGzipped(appContext, mode)
            var offset = 0
            while (scope.isActive && !ctx.closed.get() && offset < gzBytes.size) {
                val remaining = gzBytes.size - offset
                val maxChunk = minOf(remaining, FrameProtocol.MAX_DATA_PAYLOAD)
                val allowed = ctx.sendWindow.acquire(maxChunk)
                if (allowed <= 0) break
                val payload = gzBytes.copyOfRange(offset, offset + allowed)
                ws.send(FrameProtocol.encode(FrameProtocol.TYPE_DATA, streamId, payload).toByteString())
                offset += allowed
                val up = bytesUp.addAndGet(allowed.toLong())
                updateTransferStats(up = up)
            }
            if (!ctx.closed.get()) {
                ws.send(FrameProtocol.encode(FrameProtocol.TYPE_EOF, streamId).toByteString())
                ctx.localEof.set(true)
                ws.send(FrameProtocol.closeFrame(streamId, FrameProtocol.CLOSE_NORMAL).toByteString())
            }
            LogCollector.log("Logs", "sent ${gzBytes.size} B gzipped logs (stream=#$streamId)")
        } catch (e: Exception) {
            LogCollector.log("Logs", "failed to send logs: ${e.message}")
            if (!ctx.closed.get()) {
                ws.send(FrameProtocol.closeFrame(streamId, FrameProtocol.CLOSE_IO_ERROR).toByteString())
            }
        } finally {
            closeStream(ctx)
        }
    }

    private fun closeStream(ctx: StreamContext) {
        if (!ctx.closed.compareAndSet(false, true)) return
        streams.remove(ctx.id)
        lastActivityMs.set(System.currentTimeMillis()) // the idle time starts when the last connection ends
        ctx.sendWindow.close()
        runCatching { ctx.socket?.close() }
        updateActiveStreams()
    }

    private fun closeAllStreams() {
        streams.values.toList().forEach { closeStream(it) }
        streams.clear()
    }

    private fun updateActiveStreams() {
        val count = streams.size
        val status = when {
            count > 0 -> "Aktywne połączenia SSH: $count"
            RelayStateHolder.state.value.phase == SessionPhase.PAIRED -> "Połączono z PC"
            else -> RelayStateHolder.state.value.statusText
        }
        RelayStateHolder.update {
            it.copy(activeStreams = count, statusText = status)
        }
        onStatusChanged(status)
    }

    private fun updateTransferStats(up: Long = bytesUp.get(), down: Long = bytesDown.get()) {
        RelayStateHolder.update {
            it.copy(bytesUp = up, bytesDown = down)
        }
    }

    private fun buildPhoneWsUrl(rawUrl: String): String? {
        // Only TLS: over ws:// the token would travel in the clear.
        val trimmed = rawUrl.trim()
        if (!trimmed.startsWith("wss://")) return null
        val parsed = ("https://" + trimmed.removePrefix("wss://")).toHttpUrlOrNull() ?: return null
        val path = parsed.encodedPath.trimEnd('/') + "/ws/phone"
        return parsed.newBuilder().encodedPath(path).query(null).build().toString()
    }

    companion object {
        const val IDLE_TIMEOUT_MS = 30L * 60L * 1000L // 30 minutes

        fun formatCode(code: String?): String =
            if (code != null && code.length == 6) "${code.substring(0, 3)}-${code.substring(3)}"
            else code ?: "---"
    }
}
