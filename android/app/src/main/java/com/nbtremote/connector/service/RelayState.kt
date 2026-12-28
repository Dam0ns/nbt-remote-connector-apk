package com.nbtremote.connector.service

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

enum class SessionPhase {
    IDLE,
    CONNECTING,
    WAITING_FOR_PC,
    PAIRED,
    ERROR
}

data class RelayUiState(
    val phase: SessionPhase = SessionPhase.IDLE,
    val sessionCode: String? = null,
    val statusText: String = "Rozłączono",
    val networkLabel: String? = null,
    val activeStreams: Int = 0,
    val bytesUp: Long = 0L,
    val bytesDown: Long = 0L,
    val errorMessage: String? = null
)

object RelayStateHolder {
    private val _state = MutableStateFlow(RelayUiState())
    val state: StateFlow<RelayUiState> = _state.asStateFlow()

    fun update(transform: (RelayUiState) -> RelayUiState) {
        _state.value = transform(_state.value)
    }

    fun reset(statusText: String = "Rozłączono") {
        _state.value = RelayUiState(phase = SessionPhase.IDLE, statusText = statusText)
    }
}
