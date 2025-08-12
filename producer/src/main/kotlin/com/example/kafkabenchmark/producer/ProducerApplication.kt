package com.example.kafkabenchmark.producer

import com.example.kafkabenchmark.producer.messages.TestTopicMessage
import com.example.kafkabenchmark.producer.service.BenchmarkProducerService
import org.springframework.boot.ApplicationRunner
import org.springframework.boot.CommandLineRunner
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Profile
import org.springframework.kafka.core.KafkaTemplate
import java.util.*

@SpringBootApplication
@Profile("producer")
class ProducerApplication(
    private val benchmarkProducerService: BenchmarkProducerService,
) {


    @Bean
    fun commandLineRunner(): CommandLineRunner = CommandLineRunner { args ->
        val messageCount = args.getOrNull(0)?.toIntOrNull() ?: 10000
        val batchSize = args.getOrNull(1)?.toIntOrNull() ?: 100
        val threads = args.getOrNull(2)?.toIntOrNull() ?: 4

        println("=== Kafka Producer 벤치마크 시작 ===")
        println("메시지 수: $messageCount")
        println("배치 크기: $batchSize")
        println("스레드 수: $threads")
        println("===============================")

        benchmarkProducerService.runBenchmark(messageCount, batchSize, threads)
    }


//    @Bean
//    fun runner(template: KafkaTemplate<String?, TestTopicMessage?>) =
//        ApplicationRunner {
//            val scanner = Scanner(System.`in`)
//
//            while (true) {
//                print("type any message to send (to exit type 'exit'): ")
//                val input = scanner.nextLine()
//
//                if (input.lowercase() == "exit") {
//                    println("terminate application.")
//                    break
//                }
//
//                if (input.isNotBlank()) {
//                    val message = TestTopicMessage(input)
//                    template.send("test", message)
//                    println("message sent: $input")
//                } else {
//                    println("Empty message can't send.")
//                }
//            }
//
//            scanner.close()
//        }
}

fun main(args: Array<String>) {
    runApplication<ProducerApplication>(*args, init = {
        setAdditionalProfiles("producer")
    })
}
