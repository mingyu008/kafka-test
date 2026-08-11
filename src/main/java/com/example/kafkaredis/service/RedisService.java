package com.example.kafkaredis.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
@RequiredArgsConstructor
public class RedisService {

    private final StringRedisTemplate redisTemplate;

    public void setValue(String key, String value) {
        log.info("Setting value in Redis - Key: {}, Value: {}", key, value);
        redisTemplate.opsForValue().set(key, value);
    }

    public void setValueWithTTL(String key, String value, long timeoutSeconds) {
        log.info("Setting value in Redis with TTL - Key: {}, Value: {}, TTL: {}s", key, value, timeoutSeconds);
        redisTemplate.opsForValue().set(key, value, Duration.ofSeconds(timeoutSeconds));
    }

    public String getValue(String key) {
        String value = redisTemplate.opsForValue().get(key);
        log.info("Getting value from Redis - Key: {}, Value: {}", key, value);
        return value;
    }

    public boolean deleteValue(String key) {
        log.info("Deleting key from Redis: {}", key);
        Boolean result = redisTemplate.delete(key);
        return Boolean.TRUE.equals(result);
    }
}
