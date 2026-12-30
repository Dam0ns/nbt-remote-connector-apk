package com.nbtremote.connector.log

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import androidx.core.content.ContextCompat
import java.io.ByteArrayOutputStream
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.zip.GZIPOutputStream

object LogCollector {
    private const val MAX_APP_LINES = 1000
    private const val MAX_LOGCAT_BYTES = 8 * 1024 * 1024 // 8 MiB uncompressed tail cap

    const val ADB_GRANT_COMMAND =
        "adb shell pm grant com.nbtremote.connector android.permission.READ_LOGS"

    private val aaFilter = Regex(
        "(gearhead|androidauto|android\\.auto|projection|carservice|car\\.service|bluetooth|bt_|nbt|carlink|nbtremote)",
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

    /**
     * Collects diagnostic logs and returns a gzip-compressed byte array.
     *
     * Modes:
     * - "app"  : only NBT Remote Connector ring buffer
     * - "aa"   : app buffer + logcat filtered for Android Auto / Bluetooth / NBT
     * - "full" : app buffer + full recent logcat
     */
    fun collectGzipped(context: Context, rawMode: String): ByteArray {
        val mode = when (rawMode.trim().lowercase(Locale.US)) {
            "full" -> "full"
            "app" -> "app"
            else -> "aa"
        }
        val hasPerm = hasReadLogsPermission(context)

        val baos = ByteArrayOutputStream()
        GZIPOutputStream(baos).bufferedWriter(Charsets.UTF_8).use { out ->
            out.appendLine("=== NBT Remote Connector Log Bundle ===")
            out.appendLine("time: ${SimpleDateFormat("yyyy-MM-dd HH:mm:ss Z", Locale.US).format(Date())}")
            out.appendLine("mode: $mode")
            out.appendLine("device: ${Build.MANUFACTURER} ${Build.MODEL} (Android ${Build.VERSION.RELEASE}, SDK ${Build.VERSION.SDK_INT})")
            out.appendLine("READ_LOGS granted: $hasPerm")
            out.appendLine()

            out.appendLine("=== App Events ===")
            val snapshot = synchronized(lock) { appLines.toList() }
            if (snapshot.isEmpty()) {
                out.appendLine("(brak wpisów)")
            } else {
                snapshot.forEach { out.appendLine(it) }
            }
            out.appendLine()

            if (mode == "app") {
                return@use
            }

            if (!hasPerm) {
                out.appendLine("=== Logcat (unavailable) ===")
                out.appendLine("Brak uprawnienia READ_LOGS. Aby zbierać logi Android Auto z telefonu bez roota, wykonaj raz przez USB:")
                out.appendLine(ADB_GRANT_COMMAND)
                return@use
            }

            out.appendLine("=== Logcat (mode=$mode) ===")
            appendLogcat(out, filterForAA = (mode == "aa"))
        }
        return baos.toByteArray()
    }

    private fun appendLogcat(out: Appendable, filterForAA: Boolean) {
        val proc = try {
            ProcessBuilder("logcat", "-d", "-v", "threadtime")
                .redirectErrorStream(true)
                .start()
        } catch (e: Exception) {
            out.appendLine("logcat launch failed: ${e.message}")
            return
        }

        // Keep newest lines within MAX_LOGCAT_BYTES so huge buffers stay fast over LTE.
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
                    while (tailBytes > MAX_LOGCAT_BYTES && tail.isNotEmpty()) {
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
