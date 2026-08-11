package com.example.kafkaredis;

import com.example.kafkaredis.service.KafkaProducerService;
import com.example.kafkaredis.service.RedisService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(partitions = 1, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaRedisApplicationTests {

    @Autowired
    private KafkaProducerService kafkaProducerService;

    @MockBean
    private StringRedisTemplate stringRedisTemplate;

    @MockBean
    private RedisService redisService;

    @Test
    void contextLoads() {
        assertThat(kafkaProducerService).isNotNull();
        assertThat(redisService).isNotNull();
    }
}
