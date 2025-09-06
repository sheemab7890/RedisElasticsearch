package com.sheemab.RedisElasticSearch.event;

import com.sheemab.RedisElasticSearch.enums.EventType;
import com.sheemab.RedisElasticSearch.model.Product;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Data
public class ProductEvent {
    private EventType eventType; // CREATE, UPDATE, DELETE
    private Product product;
    private String error;     // optional for DLQ

    public ProductEvent(EventType eventType, Product product) {
        this.eventType = eventType;
        this.product = product;
    }

}
