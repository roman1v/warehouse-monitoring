package com.github.roman.warehouse

import mu.KotlinLogging

class SensorDataParser {
    private val log = KotlinLogging.logger {}

    fun parse(line: String): Pair<String, Int>? {
        if (line.isBlank()) {
            log.warn("Empty line received in UDP message...")
            return null
        }
        val data = line.split(";").map { it.trim() }

        if (data.size != 2) {
            log.warn("Wrong sensor data format received in UDP message: $data")
            return null
        }

        val sensorIdPart = data[0].split('=')
        val valuePart = data[1].split('=')

        if (sensorIdPart.size != 2 || valuePart.size != 2) {
            log.warn("Wrong sensor data format received in UDP message: $data")
            return null
        }

        val sensorId = sensorIdPart[1].trim()
        val valueStr = valuePart[1].trim()

        if (sensorId.isEmpty() || valueStr.isEmpty()) {
            log.warn("Wrong sensor data format received in UDP message: $data")
            return null
        }

        return sensorId to valueStr.toInt()
    }
}