package com.github.roman.centralmonitoring

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.roman.shared.SensorData
import com.github.roman.shared.StreamProperties
import com.rabbitmq.stream.Environment
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.eq
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import java.time.Instant

class CentralMonitoringServiceTest {
    
    private lateinit var monitoringProperties: MonitoringProperties
    private lateinit var streamProperties: StreamProperties
    private lateinit var service: CentralMonitoringService
    private lateinit var alarmServiceMock: AlarmService
    private lateinit var streamEnvironmentMock: Environment
    private var objectMapper:  ObjectMapper = ObjectMapper()

    @BeforeEach
    fun setup() {
        alarmServiceMock = mock()
        streamEnvironmentMock = mock()

        monitoringProperties = MonitoringProperties(
            sensors = listOf(
                MonitoringProperties.MonitoringSensor(id = "t1", threshold = 35),
                MonitoringProperties.MonitoringSensor(id = "h1", threshold = 50)
            ),
            consumer = MonitoringProperties.ConsumerProperties(
                name = "test-consumer",
                offsetStrategy = "first",
                flushIntervalSeconds = 5,
                messageIntervalCount = 100
            )
        )

        streamProperties = StreamProperties(name = "test-stream", storingDays = 3L)
        
        service = CentralMonitoringService(streamEnvironmentMock, monitoringProperties, streamProperties, alarmServiceMock, objectMapper)
    }

    @Test
    fun `should trigger alarms only for sensors exceeding thresholds`() {
        service.init()
        
        val time = Instant.now()
        val sensors = listOf(
            SensorData("t1", 30, time, "W1"),
            SensorData("t1", 40, time.plusSeconds(1), "W1"),
            SensorData("h1", 45, time.plusSeconds(2), "W1"),
            SensorData("h1", 55, time.plusSeconds(3), "W1"),
        )

        sensors.forEach { sensorData ->
            service.processSensorData(sensorData).block()
        }

        verify(alarmServiceMock, times(2)).alarm(any(), any())
        verify(alarmServiceMock).alarm(eq(sensors[1]), eq(35))
        verify(alarmServiceMock).alarm(eq(sensors[3]), eq(50))
    }
    
    @Test
    fun `should not trigger alarm for unknown sensor`() {
        service.init()
        
        val sensorData = SensorData(
            sensorId = "unknown",
            value = 100,
            receivedAt = Instant.now(),
            warehouseId = "W1"
        )
        
        service.processSensorData(sensorData).block()
        
        verify(alarmServiceMock, never()).alarm(any(), any())
    }

}
