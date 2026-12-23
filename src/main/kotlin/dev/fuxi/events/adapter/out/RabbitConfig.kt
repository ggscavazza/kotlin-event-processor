package dev.fuxi.events.adapter.out

import dev.fuxi.events.domain.EventPublisherPort
import dev.fuxi.events.domain.OutboxRecord
import org.slf4j.LoggerFactory
import org.slf4j.MDC
import org.springframework.amqp.core.Binding
import org.springframework.amqp.core.BindingBuilder
import org.springframework.amqp.core.DirectExchange
import org.springframework.amqp.core.MessageBuilder
import org.springframework.amqp.core.Queue
import org.springframework.amqp.core.QueueBuilder
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.stereotype.Component
import java.nio.charset.StandardCharsets

@Configuration
class RabbitTopologyConfig(
    @Value("\${app.rabbitmq.exchange}") private val exchangeName: String,
    @Value("\${app.rabbitmq.queue}") private val queueName: String,
    @Value("\${app.rabbitmq.routing-key}") private val routingKey: String,
    @Value("\${app.rabbitmq.dlx}") private val dlxName: String,
    @Value("\${app.rabbitmq.dlq}") private val dlqName: String,
) {
    @Bean
    fun eventsExchange(): DirectExchange = DirectExchange(exchangeName)

    @Bean
    fun deadLetterExchange(): DirectExchange = DirectExchange(dlxName)

    @Bean
    fun eventsQueue(): Queue =
        QueueBuilder
            .durable(queueName)
            .withArgument("x-dead-letter-exchange", dlxName)
            .withArgument("x-dead-letter-routing-key", "$routingKey.dlq")
            .build()

    @Bean
    fun deadLetterQueue(): Queue = QueueBuilder.durable(dlqName).build()

    @Bean
    fun eventsBinding(): Binding = BindingBuilder.bind(eventsQueue()).to(eventsExchange()).with(routingKey)

    @Bean
    fun dlqBinding(): Binding = BindingBuilder.bind(deadLetterQueue()).to(deadLetterExchange()).with("$routingKey.dlq")
}

@Component
class RabbitEventPublisher(
    private val rabbitTemplate: RabbitTemplate,
    @Value("\${app.rabbitmq.exchange}") private val exchangeName: String,
) : EventPublisherPort {
    private val log = LoggerFactory.getLogger(javaClass)

    override fun publish(record: OutboxRecord) {
        val message =
            MessageBuilder
                .withBody(record.payloadJson.toByteArray(StandardCharsets.UTF_8))
                .setHeader("x-correlation-id", record.correlationId)
                .setHeader("x-event-id", record.aggregateId.toString())
                .build()
        rabbitTemplate.send(exchangeName, record.topic, message)
        MDC.put("correlationId", record.correlationId)
        log.info("Published outbox event {} to exchange={} routingKey={}", record.id, exchangeName, record.topic)
    }
}
