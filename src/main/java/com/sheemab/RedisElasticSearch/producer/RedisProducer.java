package com.sheemab.RedisElasticSearch.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sheemab.RedisElasticSearch.event.ProductEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import java.util.Map;

@Service
@RequiredArgsConstructor
public class RedisProducer {

    private final ReactiveRedisTemplate<String, String> redisTemplate; // Use String serialization
    private final ObjectMapper objectMapper;

    private static final String STREAM_NAME = "product-stream";

    public Mono<String> sendEvent(ProductEvent event) {
        try {
            String json = objectMapper.writeValueAsString(event);
            Map<String, String> map = Map.of("data", json); // key "data" holds the JSON string
            return redisTemplate.opsForStream()
                    .add(StreamRecords.mapBacked(map).withStreamKey(STREAM_NAME))
                    .map(RecordId::getValue);
        } catch (JsonProcessingException e) {
            return Mono.error(new RuntimeException("Failed to serialize ProductEvent to JSON", e));
        }
    }

    public Mono<String> sendToDlq(String dlqName, ProductEvent event) {
        try {
            String json = objectMapper.writeValueAsString(event);
            Map<String, String> map = Map.of("data", json);
            return redisTemplate.opsForStream()
                    .add(StreamRecords.mapBacked(map).withStreamKey(dlqName))
                    .map(RecordId::getValue);
        } catch (JsonProcessingException e) {
            return Mono.error(new RuntimeException("Failed to serialize ProductEvent to JSON for DLQ", e));
        }
    }
}


