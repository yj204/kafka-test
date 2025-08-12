package com.example.kafkabenchmark.producer.config

import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Profile
import org.springframework.kafka.annotation.EnableKafka

@Configuration
@EnableKafka
@Profile("producer")
class KafkaProducerConfig {

//   @Bean
//   fun producerFactory() = ProducerFactory()
}