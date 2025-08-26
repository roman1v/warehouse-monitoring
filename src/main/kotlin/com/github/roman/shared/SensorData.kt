package com.github.roman.shared

import java.time.Instant

data class SensorData(
    val sensorId: String,
    val value: Int,
    val receivedAt: Instant,
    val warehouseId: String,
)
