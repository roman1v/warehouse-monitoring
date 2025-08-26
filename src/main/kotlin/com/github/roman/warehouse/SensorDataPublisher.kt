package com.github.roman.warehouse

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.roman.shared.SensorData
import com.github.roman.shared.StreamProperties
import mu.KotlinLogging
import reactor.core.publisher.Mono
import reactor.rabbitmq.OutboundMessage
import reactor.rabbitmq.Sender

class SensorDataPublisher(
    private val sender: Sender,
    private val objectMapper: ObjectMapper,
    private val streamProperties: StreamProperties
) {
    private val log = KotlinLogging.logger {}

    fun publish(sensorData: SensorData): Mono<Unit> {
        return Mono.fromCallable {
            val json = objectMapper.writeValueAsBytes(sensorData)
            OutboundMessage(
                "",
                streamProperties.name,
                json
            )
        }
        .flatMap { message ->
            sender.send(Mono.just(message))
        }
        .doOnSuccess {
            log.debug("Published sensor data to stream: {}", sensorData)
        }
        .doOnError { error ->
            log.error("Failed to publish sensor data: $sensorData", error)
        }
        .thenReturn(Unit)
    }
}