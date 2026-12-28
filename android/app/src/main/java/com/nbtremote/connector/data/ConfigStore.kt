package com.nbtremote.connector.data

import android.content.Context
import org.json.JSONObject

data class RelayConfig(
    val serverUrl: String,
    val token: String,
    val localPort: Int
)

class ConfigStore(context: Context) {
    private val prefs = context.getSharedPreferences("nbt_relay_prefs", Context.MODE_PRIVATE)

    fun load(): RelayConfig = RelayConfig(
        serverUrl = prefs.getString(KEY_URL, "") ?: "",
        token = prefs.getString(KEY_TOKEN, "") ?: "",
        localPort = prefs.getInt(KEY_PORT, DEFAULT_PORT)
    )

    fun save(config: RelayConfig) {
        prefs.edit()
            .putString(KEY_URL, config.serverUrl.trim())
            .putString(KEY_TOKEN, config.token.trim())
            .putInt(KEY_PORT, config.localPort)
            .apply()
    }

    companion object {
        const val DEFAULT_PORT = 2222
        private const val KEY_URL = "server_url"
        private const val KEY_TOKEN = "server_token"
        private const val KEY_PORT = "local_port"

        /**
         * Parses a pasted JSON config snippet like:
         * {"url":"wss://relay.example.duckdns.org","token":"abc...","port":2222}
         */
        fun parseJsonSnippet(raw: String): RelayConfig? = try {
            val obj = JSONObject(raw.trim())
            val url = obj.optString("url", obj.optString("server", "")).trim()
            val token = obj.optString("token", "").trim()
            val port = obj.optInt("port", DEFAULT_PORT)
            if (url.isEmpty() || token.isEmpty() || port !in 1..65535) null
            else RelayConfig(url, token, port)
        } catch (_: Exception) {
            null
        }
    }
}
