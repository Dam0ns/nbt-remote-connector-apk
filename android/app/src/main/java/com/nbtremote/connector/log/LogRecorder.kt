package com.nbtremote.connector.log

import android.content.Context
import java.io.BufferedWriter
import java.io.File
import java.io.FileWriter
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean

/**
 * Continuously records full `logcat -v threadtime` into rotated chunk files
 * under filesDir/logs/rolling/, keeping roughly the last 2 hours (capped by
 * both age and total disk size).
 *
 * Requires READ_LOGS granted once via ADB:
 *   adb shell pm grant com.nbtremote.connector android.permission.READ_LOGS
 */
class LogRecorder(private val context: Context) {
    private val running = AtomicBoolean(false)
    @Volatile
    private var workerThread: Thread? = null
    @Volatile
    private var logcatProcess: Process? = null

    fun start() {
        if (!LogCollector.hasReadLogsPermission(context)) {
            LogCollector.log("Recorder", "skipped continuous logcat: READ_LOGS not granted")
            return
        }
        if (!running.compareAndSet(false, true)) return

        val thread = Thread({ runLoop() }, "NbtLogRecorder").apply {
            isDaemon = true
        }
        workerThread = thread
        thread.start()
        LogCollector.log("Recorder", "continuous 2h rolling logcat started")
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return
        runCatching { logcatProcess?.destroy() }
        logcatProcess = null
        workerThread?.interrupt()
        workerThread = null
        LogCollector.log("Recorder", "continuous rolling logcat stopped")
    }

    fun isRunning(): Boolean = running.get()

    private fun runLoop() {
        val dir = rollingDir(context)
        dir.mkdirs()
        pruneOldChunks(dir)

        while (running.get()) {
            val proc = try {
                ProcessBuilder("logcat", "-v", "threadtime", "-T", "1")
                    .redirectErrorStream(true)
                    .start()
            } catch (e: Exception) {
                LogCollector.log("Recorder", "failed to start logcat: ${e.message}")
                running.set(false)
                return
            }
            logcatProcess = proc

            var currentFile = newChunkFile(dir)
            var writer = BufferedWriter(FileWriter(currentFile, true), 16 * 1024)
            var chunkStartMs = System.currentTimeMillis()
            var chunkBytes = currentFile.length()

            try {
                proc.inputStream.bufferedReader(Charsets.UTF_8).useLines { lines ->
                    for (line in lines) {
                        if (!running.get()) break
                        writer.write(line)
                        writer.newLine()
                        chunkBytes += line.length + 1L

                        val now = System.currentTimeMillis()
                        if (chunkBytes >= MAX_CHUNK_BYTES || (now - chunkStartMs) >= CHUNK_ROTATE_MS) {
                            writer.flush()
                            writer.close()
                            pruneOldChunks(dir)
                            currentFile = newChunkFile(dir)
                            writer = BufferedWriter(FileWriter(currentFile, true), 16 * 1024)
                            chunkStartMs = now
                            chunkBytes = 0L
                        }
                    }
                }
            } catch (_: Exception) {
                // Interrupted or process stopped
            } finally {
                runCatching { writer.flush() }
                runCatching { writer.close() }
                runCatching { proc.destroy() }
                logcatProcess = null
            }

            if (running.get()) {
                try {
                    Thread.sleep(2000L)
                } catch (_: InterruptedException) {
                    break
                }
            }
        }
    }

    private fun newChunkFile(dir: File): File {
        val ts = SimpleDateFormat("yyyyMMdd-HHmmss", Locale.US).format(Date())
        return File(dir, "logcat-$ts.log")
    }

    private fun pruneOldChunks(dir: File) {
        val cutoffMs = System.currentTimeMillis() - RETENTION_MS
        val files = dir.listFiles { f -> f.isFile && f.name.endsWith(".log") }
            ?.sortedBy { it.lastModified() }
            ?: return

        var totalBytes = files.sumOf { it.length() }
        for (f in files) {
            val tooOld = f.lastModified() < cutoffMs
            val tooLarge = totalBytes > MAX_TOTAL_BYTES
            if (tooOld || tooLarge) {
                totalBytes -= f.length()
                runCatching { f.delete() }
            }
        }
    }

    companion object {
        private const val RETENTION_MS = 2L * 60L * 60L * 1000L // 2 hours
        private const val CHUNK_ROTATE_MS = 10L * 60L * 1000L   // 10 min per file
        private const val MAX_CHUNK_BYTES = 4L * 1024L * 1024L  // 4 MiB per file
        private const val MAX_TOTAL_BYTES = 48L * 1024L * 1024L // 48 MiB rolling cap

        fun rollingDir(context: Context): File = File(context.filesDir, "logs/rolling")

        fun listChunks(context: Context): List<File> =
            rollingDir(context)
                .listFiles { f -> f.isFile && f.name.endsWith(".log") }
                ?.sortedBy { it.lastModified() }
                ?: emptyList()
    }
}
