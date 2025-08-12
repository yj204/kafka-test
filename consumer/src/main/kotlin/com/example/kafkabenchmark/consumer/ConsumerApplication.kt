package com.example.kafkabenchmark.consumer

import com.example.kafkabenchmark.consumer.messages.TestTopicMessage
import com.example.kafkabenchmark.consumer.service.BenchmarkMetricsService
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Profile
import org.springframework.kafka.annotation.KafkaListener
import java.time.Instant

@SpringBootApplication
@Profile("consumer")
class ConsumerApplication(
    private val metricsService: BenchmarkMetricsService,
    ) {

    @KafkaListener(topics = ["test"], groupId = "test", concurrency = "4")
    fun listen(value: TestTopicMessage?) {
        val currentTime = Instant.now().toEpochMilli()

        value?.let { message ->
            val latency = currentTime - message.timestamp
            metricsService.recordMessage(latency)

            if (metricsService.getTotalMessages() % 1000 == 0L) {
                println("처리된 메시지: ${metricsService.getTotalMessages()}, 평균 지연시간: ${metricsService.getAverageLatency()}ms")
            }
        }
    }

}

fun main(args: Array<String>) {
    runApplication<ConsumerApplication>(*args, init = {
        setAdditionalProfiles("consumer")
    })
}
