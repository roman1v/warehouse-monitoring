package com.github.roman.warehouse

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.roman.shared.StreamProperties
import mu.KotlinLogging
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.rabbitmq.Sender

@Configuration
@EnableConfigurationProperties(value = [WarehouseProperties::class, StreamProperties::class])
class WarehouseConfig {
    private val log = KotlinLogging.logger {}

    @Bean
    fun sensorDataParser() = SensorDataParser()

    @Bean
    fun sensorDataPublisher(
        sender: Sender,
        objectMapper: ObjectMapper,
        streamProperties: StreamProperties
    ) = SensorDataPublisher(sender, objectMapper, streamProperties)

    @Bean(initMethod = "start", destroyMethod = "close")
    fun warehouseService(
        sensorDataParser: SensorDataParser,
        sensorDataPublisher: SensorDataPublisher,
        warehouseProperties: WarehouseProperties,
    ): WarehouseService {
        log.info("Listening warehouse: ${warehouseProperties.warehouseId} on UDP ports: ${warehouseProperties.ports}")

        return WarehouseService(warehouseProperties, sensorDataParser) { sensorData ->
            sensorDataPublisher.publish(sensorData).subscribe()
        }
    }
}

@ConfigurationProperties(prefix = "warehouse")
data class WarehouseProperties(
    val warehouseId: String,
    val ports: List<Int>
)