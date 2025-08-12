package com.example.kafkabenchmark.consumer.service

import jakarta.annotation.PreDestroy
import org.springframework.stereotype.Service
import java.util.concurrent.atomic.LongAdder

@Service
class BenchmarkMetricsService {

    private val totalMessages = LongAdder()
    private val totalLatency = LongAdder()
    private val startTime = System.currentTimeMillis()

    fun recordMessage(latency: Long) {
        totalMessages.increment()
        totalLatency.add(latency)
    }

    fun getTotalMessages(): Long = totalMessages.sum()

    fun getAverageLatency(): Double {
        val total = totalMessages.sum()
        return if (total > 0) totalLatency.sum().toDouble() / total else 0.0
    }

    fun getThroughput(): Double {
        val elapsed = (System.currentTimeMillis() - startTime) / 1000.0
        return if (elapsed > 0) getTotalMessages() / elapsed else 0.0
    }

    @PreDestroy
    fun printFinalMetrics() {
        val elapsed = (System.currentTimeMillis() - startTime) / 1000.0

        println("\n=== 최종 Consumer 메트릭스 ===")
        println("총 처리된 메시지: ${getTotalMessages()}")
        println("평균 지연시간: ${String.format("%.2f", getAverageLatency())}ms")
        println("처리량: ${String.format("%.2f", getThroughput())} 메시지/초")
        println("총 실행 시간: ${String.format("%.2f", elapsed)}초")
        println("========================")
    }
}