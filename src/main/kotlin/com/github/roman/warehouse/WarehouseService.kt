package com.github.roman.warehouse

import com.github.roman.shared.SensorData
import mu.KotlinLogging
import reactor.netty.DisposableChannel
import reactor.netty.udp.UdpServer
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Clock
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean

class WarehouseService(
    private val warehouseProperties: WarehouseProperties,
    private val parser: SensorDataParser,
    private val clock: Clock = Clock.systemUTC(),
    private val onSensorData: (SensorData) -> Unit
) : AutoCloseable {
    private val log = KotlinLogging.logger {}
    private val started = AtomicBoolean(false)
    private val servers = CopyOnWriteArrayList<DisposableChannel>()

    fun start(): WarehouseService {
        if (!started.compareAndSet(false, true)) {
            log.warn("UdpListener already started")
            return this
        }
        
        try {
            warehouseProperties.ports.forEach { port ->
                startListeningOnPort(port)
            }
            log.info("Started UDP listeners on ${warehouseProperties.ports.size} ports")
        } catch (e: Exception) {
            log.error("Failed to start UDP listeners", e)
            close()
            throw e
        }
        return this
    }
    
    private fun startListeningOnPort(port: Int) {
        val server = UdpServer
            .create()
            .host("0.0.0.0")
            .port(port)
            .doOnBound { connection ->
                val addr = connection.address() as InetSocketAddress
                log.info("UDP listener bound on ${addr.hostString}:${addr.port}")
            }
            .doOnUnbound {
                log.info("UDP listener unbound from port $port")
            }
            .handle { inbound, _ ->
                inbound.receive()
                    .asString(StandardCharsets.UTF_8)
                    .doOnNext { processMessage(it) }
                    .doOnError { error ->
                        log.error("Error processing UDP message on port $port", error)
                    }
                    .retry()
                    .then()
            }
            .bindNow()
        servers.add(server)
    }
    
    private fun processMessage(message: String) {
        parser.parse(message)?.let { (sensorId, value) ->
            val sensorData = SensorData(
                sensorId = sensorId,
                value = value,
                receivedAt = Instant.now(clock),
                warehouseId = warehouseProperties.warehouseId
            )
            
            try {
                onSensorData(sensorData)
            } catch (e: Exception) {
                log.error("Error processing sensor data: $sensorData", e)
            }
        }
    }

    override fun close() {
        if (!started.compareAndSet(true, false)) {
            return
        }
        
        log.info("Shutting down UDP listeners")
        
        servers.forEach { server ->
            try {
                server.dispose()
                server.onDispose().block()
            } catch (e: Exception) {
                log.error("Error shutting UDP listener", e)
            }
        }
        servers.clear()
    }
}