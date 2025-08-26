package com.github.roman.shared

import com.fasterxml.jackson.databind.ObjectMapper
import com.rabbitmq.client.Connection
import com.rabbitmq.client.ConnectionFactory
import com.rabbitmq.stream.Environment
import mu.KotlinLogging
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter
import org.springframework.amqp.support.converter.MessageConverter
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import reactor.core.publisher.Mono
import reactor.rabbitmq.RabbitFlux
import reactor.rabbitmq.Sender
import reactor.rabbitmq.SenderOptions
import java.time.Duration.ofDays

@Configuration
@EnableConfigurationProperties(StreamProperties::class)
class RabbitStreamConfig {
    private val log = KotlinLogging.logger {}

    @Bean
    fun streamEnvironment(
        @Value("\${spring.rabbitmq.stream.host:localhost}") host: String,
        @Value("\${spring.rabbitmq.stream.port:5552}") port: Int,
        @Value("\${spring.rabbitmq.stream.username:admin}") username: String,
        @Value("\${spring.rabbitmq.stream.password:12345}") password: String,
        streamProperties: StreamProperties
    ): Environment {
        return try {
            val env = Environment.builder()
                .host(host)
                .port(port)
                .username(username)
                .password(password)
                .build()

            try {
                env.streamCreator()
                    .stream(streamProperties.name)
                    .maxAge(ofDays(streamProperties.storingDays))
                    .create()
                log.info("Created RabbitMQ stream: ${streamProperties.name}")
            } catch (e: Exception) {
                if (e.message?.contains("STREAM_ALREADY_EXISTS") != true) {
                    throw IllegalStateException("Failed to create stream: ${e.message}", e)
                } else {
                    log.info("Stream ${streamProperties.name} already exists")
                }
            }
            env
        } catch (e: Exception) {
            throw IllegalStateException("RabbitMQ Stream environment is required but not available: ${e.message}", e)
        }
    }

    @Bean
    fun reactiveConnectionMono(
        @Value("\${spring.rabbitmq.host:localhost}") host: String,
        @Value("\${spring.rabbitmq.port:5672}") port: Int,
        @Value("\${spring.rabbitmq.username:admin}") username: String,
        @Value("\${spring.rabbitmq.password:12345}") password: String
    ): Mono<Connection> {
        val connectionFactory = ConnectionFactory().apply {
            this.host = host
            this.port = port
            this.username = username
            this.password = password
            useNio()
        }
        return Mono.fromCallable { connectionFactory.newConnection("reactive-stream") }
            .cache()
    }

    @Bean
    fun senderOptions(reactiveConnectionMono: Mono<Connection>): SenderOptions {
        return SenderOptions()
            .connectionMono(reactiveConnectionMono)
    }

    @Bean
    fun sender(senderOptions: SenderOptions): Sender {
        return RabbitFlux.createSender(senderOptions)
    }

    @Bean
    fun messageConverter(objectMapper: ObjectMapper): MessageConverter {
        return Jackson2JsonMessageConverter(objectMapper)
    }
}

@ConfigurationProperties(prefix = "stream")
data class StreamProperties(
    val name: String,
    val storingDays: Long,
)
