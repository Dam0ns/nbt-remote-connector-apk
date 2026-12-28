package com.nbtremote.connector.net

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.coroutines.resume

/**
 * Selects an internet-capable Network for the WebSocket connection to the Relay.
 *
 * When the phone is connected to wireless Android Auto / CarPlay Wi-Fi
 * (172.16.224.x / 172.16.222.x — no internet), Android may still treat Wi-Fi
 * as the default network. Here we explicitly prefer a VALIDATED internet
 * network and request cellular (LTE/5G) when needed.
 *
 * Local connections to NBTApps (127.0.0.1:<port>) never use this network —
 * they always go over plain loopback.
 */
class NetworkSelector(context: Context) {
    private val cm = context.applicationContext.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

    data class Selection(
        val network: Network?,
        val label: String,
        val release: () -> Unit
    )

    suspend fun selectInternetNetwork(timeoutMs: Long = 4000L): Selection {
        // 1. Check active network first — if validated internet (e.g. home Wi-Fi or LTE), use it.
        cm.activeNetwork?.let { active ->
            val caps = cm.getNetworkCapabilities(active)
            if (isValidatedInternet(caps)) {
                val label = when {
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) == true -> "LTE/5G"
                    caps?.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) == true -> "Wi-Fi (internet)"
                    else -> "Internet"
                }
                return Selection(active, label) {}
            }
        }

        // 2. Otherwise explicitly request cellular internet (bypasses car Wi-Fi without internet).
        val requested = withTimeoutOrNull(timeoutMs) {
            requestCellularNetwork()
        }
        if (requested != null) {
            return requested
        }

        // 3. Fallback: let system default route handle it.
        return Selection(null, "Domyślna sieć") {}
    }

    private fun isValidatedInternet(caps: NetworkCapabilities?): Boolean {
        if (caps == null) return false
        return caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET) &&
            caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED)
    }

    private suspend fun requestCellularNetwork(): Selection? =
        suspendCancellableCoroutine { cont ->
            val request = NetworkRequest.Builder()
                .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
                .addTransportType(NetworkCapabilities.TRANSPORT_CELLULAR)
                .build()

            val callback = object : ConnectivityManager.NetworkCallback() {
                override fun onAvailable(network: Network) {
                    if (cont.isActive) {
                        cont.resume(
                            Selection(network, "LTE/5G (wymuszona)") {
                                runCatching { cm.unregisterNetworkCallback(this) }
                            }
                        )
                    }
                }

                override fun onUnavailable() {
                    if (cont.isActive) {
                        runCatching { cm.unregisterNetworkCallback(this) }
                        cont.resume(null)
                    }
                }
            }

            try {
                cm.requestNetwork(request, callback)
                cont.invokeOnCancellation {
                    runCatching { cm.unregisterNetworkCallback(callback) }
                }
            } catch (_: SecurityException) {
                if (cont.isActive) cont.resume(null)
            }
        }
}
