package com.github.roman.centralmonitoring

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.roman.shared.SensorData
import com.github.roman.shared.StreamProperties
import com.rabbitmq.stream.Consumer
import com.rabbitmq.stream.Environment
import com.rabbitmq.stream.OffsetSpecification
import jakarta.annotation.PostConstruct
import jakarta.annotation.PreDestroy
import mu.KotlinLogging
import reactor.core.Disposable
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import java.time.Duration

class CentralMonitoringService(
    private val streamEnvironment: Environment,
    private val monitoringProperties: MonitoringProperties,
    private val streamProperties: StreamProperties,
    private val alarmService: AlarmService,
    private val objectMapper: ObjectMapper
) {
    private val log = KotlinLogging.logger {}
    private var consumer: Consumer? = null
    private var subscription: Disposable? = null
    private val sensorThresholds = mutableMapOf<String, Int>()

    @PostConstruct
    fun init() {
        monitoringProperties.sensors.forEach { sensor ->
            sensorThresholds[sensor.id] = sensor.threshold
        }
        log.info("Initialized central monitoring service with thresholds: $sensorThresholds")
        
        startConsumer()
    }
    
    private fun startConsumer() {
        try {
            val messageFlux = createFlux()
            
            subscription = messageFlux
                .publishOn(Schedulers.parallel())
                .flatMap { (offset, body) ->
                    processSensorData(offset, body)
                        .doOnError { error ->
                            log.error("Error processing message at offset $offset", error)
                        }
                        .onErrorResume { Mono.empty() }
                }
                .subscribe(
                    { /* onNext - processsed in processSensorData */ },
                    { error -> log.error("Fatal error in reactive stream", error) },
                    { log.info("Reactive stream completed") }
                )
                
            log.info("Started consumer '${monitoringProperties.consumer.name}' - resuming from last offset after restart")
            
        } catch (e: Exception) {
            log.error("Failed to start consumer", e)
        }
    }
    
    private fun createFlux(): Flux<Pair<Long, ByteArray>> {
        return Flux.create<Pair<Long, ByteArray>> { sink ->
            consumer = streamEnvironment.consumerBuilder()
                .stream(streamProperties.name)
                .name(monitoringProperties.consumer.name)
                .offset(determineOffset())
                .autoTrackingStrategy()
                    .flushInterval(Duration.ofSeconds(monitoringProperties.consumer.flushIntervalSeconds))
                    .messageCountBeforeStorage(monitoringProperties.consumer.messageIntervalCount)
                    .builder()
                .messageHandler { context, message ->
                    if (!sink.isCancelled) {
                        sink.next(context.offset() to message.bodyAsBinary)
                    }
                }
                .build()
                
            sink.onCancel {
                consumer?.close()
                log.info("Stream cancelled, consumer was closed")
            }
        }
        .share()
    }
    
    private fun determineOffset(): OffsetSpecification {
        return when (monitoringProperties.consumer.offsetStrategy) {
            "first" -> OffsetSpecification.first()
            "last" -> OffsetSpecification.last()
            "next" -> OffsetSpecification.next()
            "stored" -> OffsetSpecification.first()
            else -> OffsetSpecification.first()
        }
    }
    
    private fun processSensorData(offset: Long, body: ByteArray): Mono<Unit> {
        return Mono.fromCallable {
            objectMapper.readValue(body, SensorData::class.java)
        }
        .subscribeOn(Schedulers.boundedElastic())
        .flatMap { sensorData ->
            processSensorData(sensorData)
        }
        .doOnSuccess {
            if (offset % 1000 == 0L) {
                log.info("Processed sensor data with offset: $offset")
            }
        }
    }
    
    fun processSensorData(sensorData: SensorData): Mono<Unit> {
        return Mono.fromRunnable<Unit> {
            log.debug("Processing sensor data: {}", sensorData)
            
            val threshold = sensorThresholds[sensorData.sensorId]
            
            if (threshold != null && sensorData.value > threshold) {
                alarmService.alarm(sensorData, threshold)
            } else {
                log.debug("Sensor ${sensorData.sensorId} is within normal range value: ${sensorData.value}")
            }
        }
        .subscribeOn(Schedulers.boundedElastic())
    }
    
    @PreDestroy
    fun cleanup() {
        subscription?.dispose()
        consumer?.close()
        log.info("Stopped CentralMonitoringService")
    }
}