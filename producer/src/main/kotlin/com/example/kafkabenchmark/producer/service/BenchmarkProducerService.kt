package com.example.kafkabenchmark.producer.service

import com.example.kafkabenchmark.producer.messages.TestTopicMessage
import kotlinx.coroutines.*
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import kotlin.system.measureTimeMillis

@Service
class BenchmarkProducerService(
    private val kafkaTemplate: KafkaTemplate<String, TestTopicMessage>,
) {

    private val successCount = AtomicLong(0)
    private val errorCount = AtomicLong(0)

    fun runBenchmark(messageCount: Int, batchSize: Int, threads: Int) {
        successCount.set(0)
        errorCount.set(0)
        val startTime = System.currentTimeMillis()

        val totalTime = measureTimeMillis {
            runBlocking {
                val jobs = mutableListOf<Job>()

                repeat(threads) { threadId ->
                    val job = launch(Dispatchers.IO) {
                        val messagesPerThread = messageCount / threads
                        val batches = messagesPerThread / batchSize

                        repeat(batches) { batchId ->
                            val batchJobs = mutableListOf<Deferred<Unit>>()

                            repeat(batchSize) { messageId ->
                                val deferred = async {
                                    val message = TestTopicMessage(
                                        id = "msg-$threadId-$batchId-$messageId",
                                        message = "Test message from thread $threadId, batch $batchId, message $messageId",
                                        timestamp = Instant.now().toEpochMilli()
                                    )
                                    sendMessage(message)
                                }
                                batchJobs.add(deferred)
                            }

                            // 배치 완료 대기
                            batchJobs.awaitAll()

                            if (batchId % 10 == 0) {
                                println("Thread $threadId: ${batchId * batchSize} 메시지 전송 완료")
                            }
                        }
                    }
                    jobs.add(job)
                }

                jobs.joinAll()
            }
        }

        val endTime = System.currentTimeMillis()
        printBenchmarkResults(messageCount, totalTime, startTime, endTime)
    }

    private suspend fun sendMessage(message: TestTopicMessage) {
        try {
            kafkaTemplate.send("test", message.id, message).get()
            successCount.incrementAndGet()
        } catch (e: Exception) {
            errorCount.incrementAndGet()
            println("메시지 전송 실패: ${e.message}")
        }
    }

    private fun printBenchmarkResults(messageCount: Int, totalTime: Long, startTime: Long, endTime: Long) {
        val throughput = (successCount.get() * 1000.0) / totalTime
        val duration = (endTime - startTime) / 1000.0

        println("\n=== 벤치마크 결과 ===")
        println("총 메시지 수: $messageCount")
        println("성공한 메시지: ${successCount.get()}")
        println("실패한 메시지: ${errorCount.get()}")
        println("총 소요 시간: ${totalTime}ms (${duration}초)")
        println("처리량: ${String.format("%.2f", throughput)} 메시지/초")
        println("평균 지연 시간: ${String.format("%.2f", totalTime.toDouble() / successCount.get())}ms/메시지")
        println("================")
    }
}
