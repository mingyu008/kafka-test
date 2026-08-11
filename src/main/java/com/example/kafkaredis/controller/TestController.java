package com.example.kafkaredis.controller;

import com.example.kafkaredis.service.KafkaProducerService;
import com.example.kafkaredis.service.RedisService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class TestController {

    private final RedisService redisService;
    private final KafkaProducerService kafkaProducerService;

    // Redis: Set key-value
    @PostMapping("/redis")
    public ResponseEntity<Map<String, String>> setRedisValue(
            @RequestParam String key,
            @RequestParam String value,
            @RequestParam(required = false) Long ttlSeconds) {
        
        if (ttlSeconds != null) {
            redisService.setValueWithTTL(key, value, ttlSeconds);
        } else {
            redisService.setValue(key, value);
        }

        Map<String, String> response = new HashMap<>();
        response.put("status", "success");
        response.put("key", key);
        response.put("value", value);
        if (ttlSeconds != null) {
            response.put("ttl", ttlSeconds + "s");
        }
        return ResponseEntity.ok(response);
    }

    // Redis: Get value by key
    @GetMapping("/redis")
    public ResponseEntity<Map<String, String>> getRedisValue(@RequestParam String key) {
        String value = redisService.getValue(key);
        Map<String, String> response = new HashMap<>();
        response.put("key", key);
        response.put("value", value != null ? value : "KEY_NOT_FOUND");
        return ResponseEntity.ok(response);
    }

    // Redis: Delete value by key
    @DeleteMapping("/redis")
    public ResponseEntity<Map<String, Object>> deleteRedisValue(@RequestParam String key) {
        boolean deleted = redisService.deleteValue(key);
        Map<String, Object> response = new HashMap<>();
        response.put("key", key);
        response.put("deleted", deleted);
        return ResponseEntity.ok(response);
    }

    // Kafka: Send message
    @PostMapping("/kafka")
    public ResponseEntity<Map<String, String>> sendKafkaMessage(
            @RequestParam(defaultValue = "test-topic") String topic,
            @RequestParam String message) {
        
        kafkaProducerService.sendMessage(topic, message);

        Map<String, String> response = new HashMap<>();
        response.put("status", "queued");
        response.put("topic", topic);
        response.put("message", message);
        return ResponseEntity.ok(response);
    }

    // Kafka: Get the last consumed message stored in Redis
    @GetMapping("/kafka/last")
    public ResponseEntity<Map<String, String>> getLastKafkaMessage() {
        String value = redisService.getValue("kafka:last-message");
        Map<String, String> response = new HashMap<>();
        response.put("key", "kafka:last-message");
        response.put("last_consumed_message", value != null ? value : "NO_MESSAGE_CONSUMED_YET");
        return ResponseEntity.ok(response);
    }
}
