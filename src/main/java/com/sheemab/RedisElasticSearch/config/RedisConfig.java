package com.sheemab.RedisElasticSearch.config;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.jsontype.impl.LaissezFaireSubTypeValidator;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.connection.stream.ObjectRecord;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ReactiveStreamOperations;
import org.springframework.data.redis.serializer.*;
import reactor.core.publisher.Mono;

@Configuration
public class RedisConfig {

    public static final String STREAM_NAME = "product-stream";
    public static final String CONSUMER_GROUP = "product-group";

    @Bean
    @Primary
    public ObjectMapper springHttpObjectMapper() {
        return new ObjectMapper()
                .findAndRegisterModules() // supports Java time, etc.
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Bean
    public ObjectMapper redisObjectMapper() {
        ObjectMapper objectMapper = new ObjectMapper();
        objectMapper.activateDefaultTyping(
                LaissezFaireSubTypeValidator.instance,
                ObjectMapper.DefaultTyping.NON_FINAL,
                JsonTypeInfo.As.PROPERTY
        );
        return objectMapper;
    }

    @Bean
    public ReactiveRedisTemplate<String, Object> reactiveRedisTemplate(
            ReactiveRedisConnectionFactory factory,
            ObjectMapper redisObjectMapper
    ) {
        RedisSerializer<Object> valueSerializer = new GenericJackson2JsonRedisSerializer(redisObjectMapper);

        RedisSerializationContext<String, Object> context = RedisSerializationContext
                .<String, Object>newSerializationContext(RedisSerializer.string())
                .value(valueSerializer)
                .build();

        return new ReactiveRedisTemplate<>(factory, context);
    }

    @Bean
    public RedisTemplate<String, Object> redisTemplateSync(LettuceConnectionFactory factory) {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(factory);

        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new Jackson2JsonRedisSerializer<>(Object.class));
        template.setHashKeySerializer(new StringRedisSerializer());
        template.setHashValueSerializer(new Jackson2JsonRedisSerializer<>(Object.class));

        template.afterPropertiesSet();
        return template;
    }

    @Bean
    public ReactiveStreamOperations<String, String, Object> reactiveStreamOperations(
            ReactiveRedisTemplate<String, Object> redisTemplate
    ) {
        return redisTemplate.opsForStream();
    }

    /**
     * Ensures the Redis Consumer Group is initialized before consuming.
     */
    @Bean
    public ApplicationRunner initConsumerGroup(ReactiveRedisTemplate<String, Object> redisTemplate,
                                               ReactiveStreamOperations<String, String, Object> streamOps) {
        return args -> {
            String streamName = "product-stream";
            String groupName = "product-group";

            // Write a dummy event to ensure the stream exists (if it doesn't already)
            redisTemplate.opsForStream()
                    .add(ObjectRecord.create(streamName, "init"))
                    .onErrorResume(e -> {
                        // ignore error if stream already exists
                        return Mono.empty();
                    })
                    .flatMap(recordId -> {
                        // Then try to create group
                        return streamOps.createGroup(streamName, ReadOffset.from("0"), groupName)
                                .doOnSuccess(v -> System.out.println("✅ Consumer group created"))
                                .doOnError(e -> {
                                    if (e.getMessage().contains("BUSYGROUP")) {
                                        // Ignore if group already exists
                                        System.out.println("⚠️ Consumer group already exists");
                                    } else {
                                        throw new RuntimeException("Failed to create consumer group", e);
                                    }
                                })
                                .onErrorResume(e -> Mono.empty()); // suppress exception after logging
                    })
                    .subscribe();
        };
    }

}




