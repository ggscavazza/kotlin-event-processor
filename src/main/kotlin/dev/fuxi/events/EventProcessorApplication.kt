package dev.fuxi.events

import dev.fuxi.events.domain.DeadLetterPort
import dev.fuxi.events.domain.FleetEventProcessor
import dev.fuxi.events.domain.ProcessedEventPort
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.scheduling.annotation.EnableScheduling

@SpringBootApplication
@EnableScheduling
class EventProcessorApplication {
    @Bean
    fun fleetEventProcessor(
        processedEventPort: ProcessedEventPort,
        deadLetterPort: DeadLetterPort,
    ): FleetEventProcessor = FleetEventProcessor(processedEventPort, deadLetterPort)
}

fun main(args: Array<String>) {
    runApplication<EventProcessorApplication>(*args)
}
