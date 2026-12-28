package com.nbtremote.connector.ui

import android.Manifest
import android.content.ClipboardManager
import android.content.Context
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import android.view.View
import android.widget.Toast
import androidx.activity.result.contract.ActivityResultContracts
import androidx.appcompat.app.AppCompatActivity
import androidx.core.content.ContextCompat
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.repeatOnLifecycle
import com.nbtremote.connector.data.ConfigStore
import com.nbtremote.connector.data.RelayConfig
import com.nbtremote.connector.databinding.ActivityMainBinding
import com.nbtremote.connector.net.LoopbackGuard
import com.nbtremote.connector.service.RelayForegroundService
import com.nbtremote.connector.service.RelayStateHolder
import com.nbtremote.connector.service.SessionPhase
import com.nbtremote.connector.tunnel.TunnelSession
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.util.Locale

class MainActivity : AppCompatActivity() {
    private lateinit var binding: ActivityMainBinding
    private lateinit var configStore: ConfigStore

    private val notificationPermissionLauncher = registerForActivityResult(
        ActivityResultContracts.RequestPermission()
    ) { /* service runs regardless; notification is best-effort on denial */ }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        binding = ActivityMainBinding.inflate(layoutInflater)
        setContentView(binding.root)

        configStore = ConfigStore(this)
        val saved = configStore.load()
        binding.inputServerUrl.setText(saved.serverUrl)
        binding.inputToken.setText(saved.token)
        binding.inputPort.setText(saved.localPort.toString())

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (ContextCompat.checkSelfPermission(this, Manifest.permission.POST_NOTIFICATIONS)
                != PackageManager.PERMISSION_GRANTED
            ) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }

        binding.btnPasteJson.setOnClickListener { pasteConfigFromClipboard() }
        binding.btnConnect.setOnClickListener { onConnectClicked() }
        binding.btnDisconnect.setOnClickListener { RelayForegroundService.stop(this) }

        lifecycleScope.launch {
            repeatOnLifecycle(Lifecycle.State.STARTED) {
                RelayStateHolder.state.collect { render(it) }
            }
        }
    }

    private fun pasteConfigFromClipboard() {
        val cm = getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        val raw = cm.primaryClip?.getItemAt(0)?.text?.toString().orEmpty()
        val parsed = ConfigStore.parseJsonSnippet(raw)
        if (parsed == null) {
            Toast.makeText(
                this,
                "Schowek nie zawiera poprawnego JSON {\"url\":\"wss://...\",\"token\":\"...\",\"port\":2222}",
                Toast.LENGTH_LONG
            ).show()
            return
        }
        binding.inputServerUrl.setText(parsed.serverUrl)
        binding.inputToken.setText(parsed.token)
        binding.inputPort.setText(parsed.localPort.toString())
        configStore.save(parsed)
        Toast.makeText(this, "Konfiguracja wklejona i zapisana", Toast.LENGTH_SHORT).show()
    }

    private fun onConnectClicked() {
        val url = binding.inputServerUrl.text?.toString()?.trim().orEmpty()
        val token = binding.inputToken.text?.toString()?.trim().orEmpty()
        val portStr = binding.inputPort.text?.toString()?.trim().orEmpty()
        val port = portStr.toIntOrNull()

        if (url.isEmpty() || (!url.startsWith("wss://") && !url.startsWith("ws://"))) {
            showError("Podaj poprawny adres serwera zaczynający się od wss://")
            return
        }
        if (token.isEmpty()) {
            showError("Podaj server token.")
            return
        }
        if (port == null || port !in 1..65535) {
            showError("Podaj poprawny port lokalny (1–65535, domyślnie 2222).")
            return
        }

        val config = RelayConfig(url, token, port)
        configStore.save(config)

        binding.btnConnect.isEnabled = false
        binding.textError.visibility = View.GONE
        binding.textStatus.text = "Sprawdzanie portu 127.0.0.1:$port…"

        lifecycleScope.launch {
            val listening = withContext(Dispatchers.IO) {
                LoopbackGuard.selfTest(port)
            }
            if (!listening) {
                binding.btnConnect.isEnabled = true
                showError("Port $port nie odpowiada — włącz w NBTApps: SSH access → Let other apps connect")
                binding.textStatus.text = "Brak odpowiedzi z NBTApps"
                return@launch
            }
            RelayForegroundService.start(this@MainActivity, config)
        }
    }

    private fun showError(message: String) {
        binding.textError.text = message
        binding.textError.visibility = View.VISIBLE
    }

    private fun render(state: com.nbtremote.connector.service.RelayUiState) {
        val active = state.phase == SessionPhase.CONNECTING ||
            state.phase == SessionPhase.WAITING_FOR_PC ||
            state.phase == SessionPhase.PAIRED

        binding.btnConnect.isEnabled = !active
        binding.btnConnect.visibility = if (active) View.GONE else View.VISIBLE
        binding.btnDisconnect.visibility = if (active) View.VISIBLE else View.GONE

        binding.inputServerUrl.isEnabled = !active
        binding.inputToken.isEnabled = !active
        binding.inputPort.isEnabled = !active
        binding.btnPasteJson.isEnabled = !active

        binding.textStatus.text = state.statusText
        binding.textNetwork.text = state.networkLabel?.let { "Sieć: $it" } ?: ""
        binding.textNetwork.visibility = if (state.networkLabel != null) View.VISIBLE else View.GONE

        val showCode = state.sessionCode != null
        binding.cardCode.visibility = if (showCode) View.VISIBLE else View.GONE
        binding.textSessionCode.text = TunnelSession.formatCode(state.sessionCode)

        val transfer = "Wysłano: ${formatBytes(state.bytesUp)}  |  Odebrano: ${formatBytes(state.bytesDown)}"
        binding.textTransfer.text = transfer
        binding.textTransfer.visibility = if (active || state.bytesUp > 0 || state.bytesDown > 0) View.VISIBLE else View.GONE

        if (!state.errorMessage.isNullOrBlank()) {
            showError(state.errorMessage)
        } else if (active) {
            binding.textError.visibility = View.GONE
        }
    }

    private fun formatBytes(bytes: Long): String {
        if (bytes < 1024L) return "$bytes B"
        val kb = bytes / 1024.0
        if (kb < 1024.0) return String.format(Locale.US, "%.1f KB", kb)
        val mb = kb / 1024.0
        return String.format(Locale.US, "%.2f MB", mb)
    }
}
