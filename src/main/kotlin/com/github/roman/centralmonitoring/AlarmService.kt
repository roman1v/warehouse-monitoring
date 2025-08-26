package com.github.roman.centralmonitoring

import com.github.roman.shared.SensorData
import mu.KotlinLogging

open class AlarmService {
    private val log = KotlinLogging.logger {}

    open fun alarm(sensorData: SensorData, threshold: Int) {
        log.error("Alarm was triggered: sensor ${sensorData.sensorId} value ${sensorData.value} exceeds threshold $threshold")
        log.error("Warehouse: ${sensorData.warehouseId}")
        log.error("Timestamp: ${sensorData.receivedAt}")
    }
}