package com.nbtremote.connector.log

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import androidx.core.content.ContextCompat
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.concurrent.TimeUnit
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

object LogCollector {
    private const val MAX_APP_LINES = 1000
    private const val MAX_LOGCAT_BYTES = 8 * 1024 * 1024     // 8 MiB uncompressed tail cap
    private const val MAX_SNAPSHOT_LOGCAT_BYTES = 4 * 1024 * 1024
    private const val MAX_DUMPSYS_BYTES = 256 * 1024       // 256 KiB per dumpsys section
    private const val MAX_SNAPSHOTS = 10
    private const val MAX_HISTORY_BYTES = 16 * 1024 * 1024 // 16 MiB uncompressed tail cap when streaming history

    const val ADB_GRANT_READ_LOGS =
        "adb shell pm grant com.nbtremote.connector android.permission.READ_LOGS"
    const val ADB_GRANT_DUMP =
        "adb shell pm grant com.nbtremote.connector android.permission.DUMP"

    // Used for the quick "aa" view — includes AA, Bluetooth, Wi-Fi and NBT keywords.
    private val aaFilter = Regex(
        "(gearhead|androidauto|android\\.auto|projection|carservice|car\\.service|bluetooth|bt_|wifi|wlan|wpa_supplicant|dhcp|connectivity|nbt|carlink|nbtremote)",
        RegexOption.IGNORE_CASE
    )

    private val appLines = ArrayDeque<String>(MAX_APP_LINES)
    private val lock = Any()
    private val timeFmt = SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS", Locale.US)

    fun hasReadLogsPermission(context: Context): Boolean =
        ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.READ_LOGS
        ) == PackageManager.PERMISSION_GRANTED

    fun hasDumpPermission(context: Context): Boolean =
        ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.DUMP
        ) == PackageManager.PERMISSION_GRANTED

    fun log(tag: String, message: String) {
        val ts = synchronized(lock) { timeFmt.format(Date()) }
        val line = "$ts [$tag] $message"
        synchronized(lock) {
            if (appLines.size >= MAX_APP_LINES) {
                appLines.removeFirst()
            }
            appLines.addLast(line)
        }
    }

    fun snapshotsDir(context: Context): File = File(context.filesDir, "logs/snapshots")

    fun listSnapshots(context: Context): List<File> =
        snapshotsDir(context)
            .listFiles { f -> f.isFile && f.name.endsWith(".txt.gz") }
            ?.sortedBy { it.lastModified() }
            ?: emptyList()

    /**
     * Saves an automatic timestamped drop snapshot immediately after a disconnect
     * or tunnel failure (logcat + app events + dumpsys if DUMP is granted).
     */
    fun saveDropSnapshot(context: Context, reason: String) {
        val dir = snapshotsDir(context)
        dir.mkdirs()

        val safeReason = reason
            .lowercase(Locale.US)
            .replace(Regex("[^a-z0-9_-]+"), "_")
            .trim('_')
            .take(32)
            .ifBlank { "drop" }
        val ts = SimpleDateFormat("yyyyMMdd-HHmmss", Locale.US).format(Date())
        val humanTs = SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS Z", Locale.US).format(Date())
        val file = File(dir, "drop-$ts-$safeReason.txt.gz")

        val hasReadLogs = hasReadLogsPermission(context)
        val hasDump = hasDumpPermission(context)
        log("Snapshot", "saving auto drop snapshot: ${file.name} (reason=$reason)")

        runCatching {
            GZIPOutputStream(FileOutputStream(file)).bufferedWriter(Charsets.UTF_8).use { out ->
                out.appendLine("=== AUTO DROP SNAPSHOT ===")
                out.appendLine("timestamp: $humanTs")
                out.appendLine("reason: $reason")
                out.appendLine("device: ${Build.MANUFACTURER} ${Build.MODEL} (Android ${Build.VERSION.RELEASE}, SDK ${Build.VERSION.SDK_INT})")
                out.appendLine("READ_LOGS: $hasReadLogs | DUMP: $hasDump")
                out.appendLine()

                appendAppEvents(out)
                out.appendLine()

                if (hasDump) {
                    appendDumpsysSections(out)
                } else {
                    out.appendLine("=== Dumpsys (unavailable: DUMP not granted) ===")
                    out.appendLine(ADB_GRANT_DUMP)
                    out.appendLine()
                }

                if (hasReadLogs) {
                    out.appendLine("=== Logcat at drop (full tail) ===")
                    appendLogcat(out, filterForAA = false, maxBytes = MAX_SNAPSHOT_LOGCAT_BYTES)
                } else {
                    out.appendLine("=== Logcat (unavailable: READ_LOGS not granted) ===")
                    out.appendLine(ADB_GRANT_READ_LOGS)
                }
            }
            pruneSnapshots(dir)
        }.onFailure { e ->
            log("Snapshot", "failed saving snapshot: ${e.message}")
        }
    }

    private fun pruneSnapshots(dir: File) {
        val files = dir.listFiles { f -> f.isFile && f.name.endsWith(".txt.gz") }
            ?.sortedBy { it.lastModified() }
            ?: return
        if (files.size > MAX_SNAPSHOTS) {
            files.take(files.size - MAX_SNAPSHOTS).forEach { runCatching { it.delete() } }
        }
    }

    /**
     * Collects diagnostic logs and returns a gzip-compressed byte array.
     *
     * Modes:
     * - "full"      (default): app events + full current logcat + dumpsys (if DUMP) + snapshot index
     * - "history"            : app events + saved auto drop snapshots + rolling 2h logcat chunks
     * - "snapshots"          : only saved automatic drop snapshots
     * - "aa"                 : quick filtered view (AA + Wi-Fi + Bluetooth + NBT)
     * - "app"                : only NBT Remote Connector ring buffer
     */
    fun collectGzipped(context: Context, rawMode: String): ByteArray {
        val mode = when (rawMode.trim().lowercase(Locale.US)) {
            "aa" -> "aa"
            "app" -> "app"
            "history" -> "history"
            "snapshots" -> "snapshots"
            else -> "full"
        }
        val hasPerm = hasReadLogsPermission(context)
        val hasDump = hasDumpPermission(context)
        val snapshots = listSnapshots(context)
        val rollingChunks = LogRecorder.listChunks(context)

        val baos = ByteArrayOutputStream()
        GZIPOutputStream(baos).bufferedWriter(Charsets.UTF_8).use { out ->
            out.appendLine("=== NBT Remote Connector Log Bundle ===")
            out.appendLine("time: ${SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS Z", Locale.US).format(Date())}")
            out.appendLine("mode: $mode")
            out.appendLine("device: ${Build.MANUFACTURER} ${Build.MODEL} (Android ${Build.VERSION.RELEASE}, SDK ${Build.VERSION.SDK_INT})")
            out.appendLine("READ_LOGS granted: $hasPerm")
            out.appendLine("DUMP granted: $hasDump")
            out.appendLine("saved drop snapshots: ${snapshots.size}")
            out.appendLine("rolling logcat chunks (2h): ${rollingChunks.size}")
            out.appendLine()

            if (mode == "snapshots") {
                appendSnapshots(out, snapshots)
                return@use
            }

            appendAppEvents(out)
            out.appendLine()

            if (mode == "app") {
                return@use
            }

            if (mode == "history") {
                appendSnapshots(out, snapshots)
                out.appendLine()
                appendRollingHistory(out, rollingChunks)
                return@use
            }

            // "full" (default) and "aa"
            if (snapshots.isNotEmpty()) {
                out.appendLine("=== Saved Drop Snapshots (use ?mode=snapshots or ?mode=history) ===")
                snapshots.forEach { f ->
                    val ts = SimpleDateFormat("yyyy-MM-dd HH:mm:ss", Locale.US).format(Date(f.lastModified()))
                    out.appendLine("- ${f.name} ($ts, ${f.length()} B)")
                }
                out.appendLine()
            }

            if (mode == "full") {
                if (hasDump) {
                    appendDumpsysSections(out)
                } else {
                    out.appendLine("=== Dumpsys (unavailable: DUMP not granted) ===")
                    out.appendLine(ADB_GRANT_DUMP)
                    out.appendLine()
                }
            }

            if (!hasPerm) {
                out.appendLine("=== Logcat (unavailable) ===")
                out.appendLine("Brak uprawnienia READ_LOGS. Aby zbierać logi bez roota, wykonaj raz przez USB:")
                out.appendLine(ADB_GRANT_READ_LOGS)
                out.appendLine(ADB_GRANT_DUMP)
                out.appendLine("Jeśli nowszy Android pyta o zgodę lub blokuje dostęp, alternatywą jest Shizuku.")
                return@use
            }

            out.appendLine("=== Logcat (mode=$mode) ===")
            appendLogcat(out, filterForAA = (mode == "aa"), maxBytes = MAX_LOGCAT_BYTES)
        }
        return baos.toByteArray()
    }

    private fun appendAppEvents(out: Appendable) {
        out.appendLine("=== App Events ===")
        val snapshot = synchronized(lock) { appLines.toList() }
        if (snapshot.isEmpty()) {
            out.appendLine("(brak wpisów)")
        } else {
            snapshot.forEach { out.appendLine(it) }
        }
    }

    private fun appendSnapshots(out: Appendable, snapshots: List<File>) {
        out.appendLine("=== Auto Drop Snapshots (${snapshots.size}) ===")
        if (snapshots.isEmpty()) {
            out.appendLine("(brak zapisanych zrzutów po zerwaniu)")
            return
        }
        for (f in snapshots) {
            out.appendLine("--- BEGIN ${f.name} ---")
            runCatching {
                GZIPInputStream(FileInputStream(f)).bufferedReader(Charsets.UTF_8).use { reader ->
                    var line = reader.readLine()
                    while (line != null) {
                        out.appendLine(line)
                        line = reader.readLine()
                    }
                }
            }.onFailure { e ->
                out.appendLine("(błąd odczytu ${f.name}: ${e.message})")
            }
            out.appendLine("--- END ${f.name} ---")
            out.appendLine()
        }
    }

    private fun appendRollingHistory(out: Appendable, chunks: List<File>) {
        out.appendLine("=== Rolling Logcat History (last ~2h, ${chunks.size} files) ===")
        if (chunks.isEmpty()) {
            out.appendLine("(brak plików historii — upewnij się, że READ_LOGS jest nadane i usługa działała)")
            return
        }

        // Stream from newest backwards only as much as fits MAX_HISTORY_BYTES, then print oldest -> newest.
        val selected = ArrayDeque<File>()
        var total = 0L
        for (f in chunks.asReversed()) {
            if (total > 0L && total + f.length() > MAX_HISTORY_BYTES) break
            selected.addFirst(f)
            total += f.length()
        }
        if (selected.size < chunks.size) {
            out.appendLine("(pokazano ${selected.size} najnowszych z ${chunks.size} plików, limit ${MAX_HISTORY_BYTES / (1024 * 1024)} MiB)")
        }

        for (f in selected) {
            out.appendLine("--- CHUNK ${f.name} (${f.length()} B) ---")
            runCatching {
                f.bufferedReader(Charsets.UTF_8).use { reader ->
                    var line = reader.readLine()
                    while (line != null) {
                        out.appendLine(line)
                        line = reader.readLine()
                    }
                }
            }.onFailure { e ->
                out.appendLine("(błąd odczytu ${f.name}: ${e.message})")
            }
        }
    }

    private fun appendDumpsysSections(out: Appendable) {
        val commands = listOf(
            "dumpsys wifi" to listOf("dumpsys", "wifi"),
            "dumpsys bluetooth_manager" to listOf("dumpsys", "bluetooth_manager"),
            "dumpsys activity service gearhead (Android Auto)" to listOf(
                "dumpsys", "activity", "service", "com.google.android.projection.gearhead"
            )
        )
        for ((title, cmd) in commands) {
            out.appendLine("=== $title ===")
            runCommandCapped(cmd, out, MAX_DUMPSYS_BYTES)
            out.appendLine()
        }
    }

    private fun runCommandCapped(cmd: List<String>, out: Appendable, maxBytes: Int) {
        val proc = try {
            ProcessBuilder(cmd).redirectErrorStream(true).start()
        } catch (e: Exception) {
            out.appendLine("command failed: ${e.message}")
            return
        }
        var written = 0
        var truncated = false
        try {
            proc.inputStream.bufferedReader(Charsets.UTF_8).useLines { lines ->
                for (line in lines) {
                    val len = line.length + 1
                    if (written + len > maxBytes) {
                        truncated = true
                        break
                    }
                    out.append(line).append('\n')
                    written += len
                }
            }
            proc.waitFor(5, TimeUnit.SECONDS)
        } catch (e: Exception) {
            out.appendLine("read error: ${e.message}")
        } finally {
            runCatching { proc.destroy() }
        }
        if (truncated) {
            out.appendLine("... (obcięto przy ${maxBytes / 1024} KiB)")
        }
    }

    private fun appendLogcat(out: Appendable, filterForAA: Boolean, maxBytes: Int) {
        val proc = try {
            ProcessBuilder("logcat", "-d", "-v", "threadtime")
                .redirectErrorStream(true)
                .start()
        } catch (e: Exception) {
            out.appendLine("logcat launch failed: ${e.message}")
            return
        }

        // Keep newest lines within maxBytes so huge buffers stay fast over LTE.
        val tail = ArrayDeque<String>()
        var tailBytes = 0
        var totalMatched = 0
        try {
            proc.inputStream.bufferedReader(Charsets.UTF_8).useLines { lines ->
                for (line in lines) {
                    if (filterForAA && !aaFilter.containsMatchIn(line)) continue
                    totalMatched++
                    val len = line.length + 1
                    tail.addLast(line)
                    tailBytes += len
                    while (tailBytes > maxBytes && tail.isNotEmpty()) {
                        tailBytes -= (tail.removeFirst().length + 1)
                    }
                }
            }
            proc.waitFor()
        } catch (e: Exception) {
            out.appendLine("logcat read error: ${e.message}")
        } finally {
            runCatching { proc.destroy() }
        }

        if (tail.size < totalMatched) {
            out.appendLine("(obcięto do ostatnich ${tail.size} z $totalMatched linii)")
        }
        for (line in tail) {
            out.append(line).append('\n')
        }
    }
}
