package com.sheemab.RedisElasticSearch.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sheemab.RedisElasticSearch.event.ProductEvent;
import com.sheemab.RedisElasticSearch.producer.RedisProducer;
import com.sheemab.RedisElasticSearch.service.ProductSearchService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class RedisConsumer {

    private final ReactiveRedisTemplate<String, String> redisTemplate;
    private final ProductSearchService searchService;
    private final RedisProducer producer;
    private final ObjectMapper objectMapper;

    private static final String STREAM_NAME = "product-stream";
    private static final String CONSUMER_GROUP = "product-group";
    private static final String CONSUMER_NAME = "consumer-1";
    private static final String DLQ_STREAM = "product-dlq";

    @Scheduled(fixedRate = 5000)
    public void consumeEvents() {
        log.info("Consumer is running...");
        redisTemplate.opsForStream()
                .read(
                        Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
                        StreamReadOptions.empty().count(10).block(Duration.ofSeconds(2)),
                        StreamOffset.create(STREAM_NAME, ReadOffset.lastConsumed())
                ).flatMap(record -> {
                    Map<Object, Object> valueMap = record.getValue();
                    Object raw = valueMap.get("data");

                    if (raw == null) {
                        log.warn("Missing 'data' field in record: {}", valueMap);
                        return Mono.empty(); // or send to DLQ
                    }
                    String json = raw.toString(); //  Convert to String

                    try {
                        ProductEvent event = objectMapper.readValue(json, ProductEvent.class);
                        log.info("Consumed Event Type: {}, Product ID: {}", event.getEventType(), event.getProduct().getId());

                        return processEvent(event)
                                .then(redisTemplate.opsForStream().acknowledge(STREAM_NAME, CONSUMER_GROUP, record.getId()))
                                .doOnSuccess(ack -> log.info("Acknowledged message: {}", record.getId()))
                                .onErrorResume(e -> {
                                    log.error("Failed processing event: {} | Reason: {}", event, e.getMessage());
                                    return producer.sendToDlq(DLQ_STREAM, event).then(Mono.just(0L));
                                });
                    } catch (JsonProcessingException e) {
                        log.error("Failed to deserialize JSON: {}", e.getMessage(), e);
                        return Mono.empty(); // Optional: send raw event to DLQ
                    }

                }).switchIfEmpty(Mono.fromRunnable(() -> log.debug("No new messages to consume.")))
                .subscribe();
    }

    private Mono<Void> processEvent(ProductEvent event) {
        return switch (event.getEventType()) {
            case CREATE, UPDATE -> searchService.indexProduct(event.getProduct())
                    .doOnSuccess(unused -> log.info("Indexed Product: {}", event.getProduct().getId()))
                    .then();

            case DELETE -> searchService.deleteProduct(event.getProduct().getId())
                    .doOnSuccess(unused -> log.info("Deleted Product: {}", event.getProduct().getId()))
                    .then();

            default -> Mono.error(new IllegalStateException("Unknown event type: " + event.getEventType()));
        };
    }
}









//
//@Service
//@RequiredArgsConstructor
//@Slf4j
//public class RedisConsumer {
//
//    private final ReactiveStreamOperations<String, String, Object> streamOps;
//    private final ProductSearchService searchService;
//    private final RedisProducer producer;
//
//    private static final String STREAM_NAME = "product-stream";
//    private static final String CONSUMER_GROUP = "product-group";
//    private static final String CONSUMER_NAME = "consumer-1";
//    private static final String DLQ_STREAM = "product-dlq";
//
//
//    @Scheduled(fixedRate = 5000)
//    public void consumeEvents() {
//        streamOps.read(
//                Consumer.from(CONSUMER_GROUP, CONSUMER_NAME),
//                StreamReadOptions.empty().count(10).block(Duration.ofSeconds(2)),
//                StreamOffset.create(STREAM_NAME, ReadOffset.lastConsumed())
//        ).flatMap(record -> {
//            ProductEvent event = (ProductEvent) record.getValue();
//            log.info("Consumed Event Type: {}, Product ID: {}", event.getEventType(), event.getProduct().getId());
//
//            return processEvent(event)
//                    .then(streamOps.acknowledge(STREAM_NAME, CONSUMER_GROUP, record.getId()))
//                    .doOnSuccess(ackCount -> log.info("Acknowledged {} message(s)", ackCount))
//                    .onErrorResume(e -> {
//                        log.error("Failed processing event: {} | Reason: {}", event, e.getMessage());
//                        // Send to DLQ but do NOT acknowledge here
//                        return producer.sendToDlq(DLQ_STREAM, event)
//                                .then(Mono.just(0L)); // Convert to Mono<Long> to match ack return type
//                    });
//        }).switchIfEmpty(Mono.fromRunnable(() -> log.debug("No new messages to consume.")))
//          .subscribe();
//    }
//
//
//
//    private Mono<Void> processEvent(ProductEvent event) {
//        switch (event.getEventType()) {
//            case CREATE, UPDATE -> {
//                return searchService.indexProduct(event.getProduct())
//                        .doOnSuccess(unused -> log.info("Indexed Product: {}", event.getProduct().getId()))
//                        .then();
//            }
//            case DELETE -> {
//                return searchService.deleteProduct(event.getProduct().getId())
//                        .doOnSuccess(unused -> log.info("Deleted Product: {}", event.getProduct().getId()))
//                        .then();
//            }
//            default -> {
//                return Mono.error(new IllegalStateException("Unknown event type: " + event.getEventType()));
//            }
//        }
//    }
//}
