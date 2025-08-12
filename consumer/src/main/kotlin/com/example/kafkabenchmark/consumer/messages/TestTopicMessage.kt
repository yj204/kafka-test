package com.example.kafkabenchmark.consumer.messages

import java.time.Instant

data class TestTopicMessage(
    val id: String,
    val message: String? = null,
    val timestamp: Long = Instant.now().toEpochMilli(),
)
