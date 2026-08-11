package com.example.kafkaredis.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public CompletableFuture<SendResult<String, String>> sendMessage(String topic, String message) {
        log.info("Sending message to Kafka Topic: '{}' - Message: '{}'", topic, message);
        CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, message);
        
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Successfully sent message to topic [{}] with offset [{}]", 
                        topic, result.getRecordMetadata().offset());
            } else {
                log.error("Unable to send message to topic [{}] due to : {}", topic, ex.getMessage());
            }
        });
        return future;
    }
}
