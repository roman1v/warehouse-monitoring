package com.github.roman.warehouse

import com.github.roman.shared.SensorData
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.mockito.kotlin.atLeastOnce
import org.mockito.kotlin.mock
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class WarehouseServiceTest {
    
    private lateinit var warehouseService: WarehouseService
    private lateinit var clockMock: Clock
    private lateinit var sensorDataParser: SensorDataParser
    
    private val fixedInstant = Instant.parse("2024-01-15T10:30:45Z")
    
    @BeforeEach
    fun setup() {
        sensorDataParser = SensorDataParser()
        
        clockMock = mock()
        whenever(clockMock.instant()).thenReturn(fixedInstant)
        whenever(clockMock.zone).thenReturn(ZoneId.of("UTC"))
    }
    
    @AfterEach
    fun tearDown() {
        if (::warehouseService.isInitialized) {
            warehouseService.close()
        }
    }
    
    @Test
    fun `should parse valid datagram with correct timestamp`() {
        val port = assignUdpPort()
        val properties = WarehouseProperties("W1", listOf(port))
        
        val latch = CountDownLatch(1)
        var receivedData: SensorData? = null
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            receivedData = sensorData
            latch.countDown()
        }.start()

        sendUdpData(port, "sensor_id=t1;value=42")
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Should receive sensor data")
        
        assertEquals("t1", receivedData?.sensorId)
        assertEquals(42, receivedData?.value)
        assertEquals("W1", receivedData?.warehouseId)
        
        assertEquals(fixedInstant, receivedData?.receivedAt)
        
        verify(clockMock, atLeastOnce()).instant()
    }
    
    @Test
    fun `should ignore malformed lines and only call clock for valid data`() {
        val port = assignUdpPort()
        val properties = WarehouseProperties("W1", listOf(port))
        
        val instant1 = Instant.parse("2024-01-15T14:00:00Z")
        val instant2 = Instant.parse("2024-01-15T14:00:01Z")
        
        whenever(clockMock.instant()).thenReturn(instant1, instant2)

        val latch = CountDownLatch(2)
        val receivedData = mutableListOf<SensorData>()
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            synchronized(receivedData) {
                receivedData.add(sensorData)
            }
            latch.countDown()
        }.start()

        sendUdpData(port, "wrong data")
        sendUdpData(port, "sensor_id=;value=25")
        
        sendUdpData(port, "sensor_id=s1;value=100")
        sendUdpData(port, "sensor_id=s2;value=200")
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Should receive valid sensor data")
        
        assertEquals(2, receivedData.size)
        
        assertEquals("s1", receivedData[0].sensorId)
        assertEquals(100, receivedData[0].value)
        assertEquals(instant1, receivedData[0].receivedAt)
        
        assertEquals("s2", receivedData[1].sensorId)
        assertEquals(200, receivedData[1].value)
        assertEquals(instant2, receivedData[1].receivedAt)
        
        verify(clockMock, times(2)).instant()
    }

    @Test
    fun `should process data from multiple ports with correct timestamps`() {
        val port1 = assignUdpPort()
        val port2 = assignUdpPort()
        val properties = WarehouseProperties("W1", listOf(port1, port2))
        
        val instant1 = Instant.parse("2024-01-15T16:00:00Z")
        val instant2 = Instant.parse("2024-01-15T16:00:01Z")
        
        whenever(clockMock.instant()).thenReturn(instant1, instant2)
        
        val latch = CountDownLatch(2)
        val receivedData = mutableListOf<SensorData>()
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            synchronized(receivedData) {
                receivedData.add(sensorData)
            }
            latch.countDown()
        }.start()

        sendUdpData(port1, "sensor_id=t1;value=10")
        sendUdpData(port2, "sensor_id=h1;value=20")
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Should receive data from both ports")
        
        val idToSensor = receivedData.associateBy { it.sensorId }
        assertEquals(10, idToSensor.getValue("t1").value)
        assertEquals(20, idToSensor.getValue("h1").value)
        
        val t1Data = idToSensor.getValue("t1")
        val h1Data = idToSensor.getValue("h1")
        
        val timestamps = setOf(t1Data.receivedAt, h1Data.receivedAt)
        assertTrue(timestamps.contains(instant1))
        assertTrue(timestamps.contains(instant2))
        
        verify(clockMock, times(2)).instant()
    }
    
    @Test
    fun `should handle rapid sensor data with sequential timestamps`() {
        val port = assignUdpPort()
        val properties = WarehouseProperties("W1", listOf(port))
        
        val baseInstant = Instant.parse("2024-01-15T18:00:00Z")
        val instants = (0..4).map { baseInstant.plusSeconds(it.toLong()) }
        
        whenever(clockMock.instant()).thenReturn(instants.first(), *instants.drop(1).toTypedArray())
        
        val latch = CountDownLatch(5)
        val receivedData = mutableListOf<SensorData>()
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            synchronized(receivedData) {
                receivedData.add(sensorData)
            }
            latch.countDown()
        }.start()

        repeat(5) { i ->
            sendUdpData(port, "sensor_id=rapid$i;value=${i * 10}")
        }
        
        assertTrue(latch.await(3, TimeUnit.SECONDS), "Should receive all rapid sensor data")
        
        assertEquals(5, receivedData.size)
        
        receivedData.forEachIndexed { index, sensorData ->
            assertEquals("rapid$index", sensorData.sensorId)
            assertEquals(index * 10, sensorData.value)
            assertEquals(instants[index], sensorData.receivedAt)
        }
        
        verify(clockMock, times(5)).instant()
    }
    
    @Test
    fun `should use same timestamp for concurrent messages`() {
        val port = assignUdpPort()
        val properties = WarehouseProperties("CONCURRENT-WH", listOf(port))
        
        val sameInstant = Instant.parse("2024-01-15T20:00:00Z")
        whenever(clockMock.instant()).thenReturn(sameInstant)
        
        val latch = CountDownLatch(3)
        val receivedData = mutableListOf<SensorData>()
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            synchronized(receivedData) {
                receivedData.add(sensorData)
            }
            latch.countDown()
        }.start()

        sendUdpData(port, "sensor_id=c1;value=10")
        sendUdpData(port, "sensor_id=c2;value=20")
        sendUdpData(port, "sensor_id=c3;value=30")
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Should receive all messages")
        
        assertEquals(3, receivedData.size)
        
        receivedData.forEach { sensorData ->
            assertEquals(sameInstant, sensorData.receivedAt)
            assertEquals("CONCURRENT-WH", sensorData.warehouseId)
        }
        
        verify(clockMock, times(3)).instant()
    }
    
    @Test
    fun `should handle exception in callback without affecting timestamp processing`() {
        val port = assignUdpPort()
        val properties = WarehouseProperties("W1", listOf(port))
        
        val instant1 = Instant.parse("2024-01-15T22:00:00Z")
        val instant2 = Instant.parse("2024-01-15T22:00:01Z")
        
        whenever(clockMock.instant()).thenReturn(instant1, instant2)
        
        var callCount = 0
        val latch = CountDownLatch(2)
        val capturedData = mutableListOf<SensorData>()
        
        warehouseService = WarehouseService(properties, sensorDataParser, clockMock) { sensorData ->
            callCount++
            if (callCount == 1) {
                latch.countDown()
                throw RuntimeException("Test exception in callback")
            }
            capturedData.add(sensorData)
            latch.countDown()
        }.start()

        sendUdpData(port, "sensor_id=test1;value=10")
        sendUdpData(port, "sensor_id=test2;value=20")
        
        assertTrue(latch.await(2, TimeUnit.SECONDS), "Should handle both messages despite exception")
        
        assertEquals(1, capturedData.size)
        assertEquals("test2", capturedData[0].sensorId)
        assertEquals(instant2, capturedData[0].receivedAt)
        
        verify(clockMock, times(2)).instant()
    }

    private fun sendUdpData(port: Int, line: String) {
        DatagramSocket().use { socket ->
            val data = line.toByteArray()
            val packet = DatagramPacket(data, data.size, InetAddress.getByName("127.0.0.1"), port)
            socket.send(packet)
        }
    }

    private fun assignUdpPort(): Int {
        DatagramSocket(0).use { socket -> return socket.localPort }
    }
}