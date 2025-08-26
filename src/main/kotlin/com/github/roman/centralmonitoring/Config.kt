package com.github.roman.centralmonitoring

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.roman.shared.StreamProperties
import com.rabbitmq.stream.Environment
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
@EnableConfigurationProperties(MonitoringProperties::class, StreamProperties::class)
class CentralMonitoringConfig {

    @Bean
    fun alarmService() = AlarmService()
    
    @Bean
    fun centralMonitoringService(
        streamEnvironment: Environment,
        monitoringProperties: MonitoringProperties,
        streamProperties: StreamProperties,
        alarmService: AlarmService,
        objectMapper: ObjectMapper,
    ) = CentralMonitoringService(streamEnvironment, monitoringProperties, streamProperties, alarmService, objectMapper)
}

@ConfigurationProperties(prefix = "central-monitoring")
data class MonitoringProperties(
    val sensors: List<MonitoringSensor>,
    val consumer: ConsumerProperties
) {
    data class MonitoringSensor(
        val id: String,
        val threshold: Int
    )

    data class ConsumerProperties(
        val name: String,
        val offsetStrategy: String,
        val flushIntervalSeconds: Long,
        val messageIntervalCount: Int,
    )
}