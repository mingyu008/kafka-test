package com.example.kafkaredis.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaConsumerService {

    private final RedisService redisService;

    @KafkaListener(topics = "test-topic", groupId = "test-group")
    public void consume(String message) {
        log.info("Received message from Kafka 'test-topic': '{}'", message);
        
        // Let's store the message in Redis to demonstrate integration
        redisService.setValue("kafka:last-message", message);
        log.info("Successfully cached Kafka message in Redis under key 'kafka:last-message'");
    }
}
