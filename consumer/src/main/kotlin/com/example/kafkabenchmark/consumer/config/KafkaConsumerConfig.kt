package com.example.kafkabenchmark.consumer.config

import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.admin.NewTopic
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Profile
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.core.KafkaAdmin

@Configuration
@EnableKafka
@Profile("consumer")
class KafkaConsumerConfig {

    @Bean
    fun kafkaAdmin(): KafkaAdmin {
        return KafkaAdmin(
            mapOf(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG to "localhost:29092,localhost:39092,localhost:49092"
            )
        )
    }


    @Bean
    fun topic() = NewTopic("test", 10, 2)

    @KafkaListener(topics = ["test"], groupId = "test")
    fun listen(value: String?) {
        println(value)
    }

}