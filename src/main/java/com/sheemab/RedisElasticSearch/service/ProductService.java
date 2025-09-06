package com.sheemab.RedisElasticSearch.service;



import com.sheemab.RedisElasticSearch.dto.ProductDto;
import com.sheemab.RedisElasticSearch.enums.EventType;
import com.sheemab.RedisElasticSearch.event.ProductEvent;
import com.sheemab.RedisElasticSearch.model.Product;
import com.sheemab.RedisElasticSearch.producer.RedisProducer;
import com.sheemab.RedisElasticSearch.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import org.modelmapper.ModelMapper;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * ProductService handles business logic for Product CRUD operations.
 *
 * Responsibilities:
 *  - Perform database operations (create, update, delete) using ProductRepository.
 *  - Convert between Product (entity) and ProductDto (API layer object) using ModelMapper.
 *  - Publish ProductEvent messages to Redis Streams via RedisProducer.
 *
 * Flow:
 *  User -> Controller -> ProductService -> DB + Redis Stream
 */
@Service
@RequiredArgsConstructor
public class ProductService {

    // Reactive Mongo repository (or R2DBC repo) for persistence
    private final ProductRepository productRepo;

    // Publishes events to Redis Streams
    private final RedisProducer producer;

    // Maps between DTOs and Entities
    private final ModelMapper modelMapper;



    /**
     * Create a new Product.
     *
     * Steps:
     *  1. Convert ProductDto -> Product entity
     *  2. Save Product in DB
     *  3. Publish CREATE event to Redis
     *  4. Return saved Product as ProductDto
     */
    public Mono<ProductDto> createProduct(ProductDto productDto) {
        Product product = Product.builder()
                .name(productDto.getName())
                .price(productDto.getPrice())
                .category(productDto.getCategory())
                .build();

        return productRepo.save(product)
                .flatMap(saved -> {
                    ProductEvent event = new ProductEvent(EventType.CREATE, saved);
                    return producer.sendEvent(event)
                            .thenReturn(modelMapper.map(saved, ProductDto.class));
                });
    }

    /**
     * Update an existing Product.
     *
     * Steps:
     *  1. Find product by ID
     *  2. Update fields from ProductDto
     *  3. Save updated Product in DB
     *  4. Publish UPDATE event to Redis
     *  5. Return updated Product as ProductDto
     */
    public Mono<ProductDto> updateProduct(String id, ProductDto productDto) {
        return productRepo.findById(id)
                .flatMap(existing -> {
                    existing.setName(productDto.getName());
                    existing.setPrice(productDto.getPrice());
                    existing.setCategory(productDto.getCategory());

                    return productRepo.save(existing);
                })
                .flatMap(updated -> {
                    ProductEvent event = new ProductEvent(EventType.UPDATE, updated);
                    return producer.sendEvent(event)
                            .thenReturn(modelMapper.map(updated, ProductDto.class));
                });
    }

    /**
     * Delete a Product.
     *
     * Steps:
     *  1. Find product by ID
     *  2. Delete from DB
     *  3. Publish DELETE event to Redis
     */
    public Mono<Void> deleteProduct(String id) {
        return productRepo.findById(id)
                .flatMap(existing ->
                        productRepo.delete(existing)
                                .then(producer.sendEvent(new ProductEvent(EventType.DELETE, existing)))
                )
                .switchIfEmpty(Mono.empty())  // In case product not found
                .then();
    }

}


//public Mono<ProductDto> createProduct(ProductDto productDto) {
//
//    // Convert DTO -> Entity
//    Product product = Product.builder()
//            .name(productDto.getName())
//            .price(productDto.getPrice())
//            .category(productDto.getCategory())
//            .build();
//
//    return productRepo.save(product)
//            .flatMap(saved ->
//                    // Immediately index in Elasticsearch
//                    searchService.indexProduct(saved)
//                            .then(producer.sendEvent(new ProductEvent(EventType.CREATE, saved)))
//                            .thenReturn(modelMapper.map(saved, ProductDto.class))
//            );
//}



//public Mono<ProductDto> updateProduct(String id, ProductDto productDto) {
//    return productRepo.findById(id)
//            .flatMap(existing -> {
//                // Update fields
//                existing.setName(productDto.getName());
//                existing.setPrice(productDto.getPrice());
//                existing.setCategory(productDto.getCategory());
//
//                // Save updated entity in DB
//                return productRepo.save(existing);
//            })
//            .flatMap(updated ->
//                    // Also update Elasticsearch immediately
//                    searchService.indexProduct(updated)
//                            .then(producer.sendEvent(new ProductEvent(EventType.UPDATE, updated)))
//                            .thenReturn(modelMapper.map(updated, ProductDto.class))
//            );
//}


//public Mono<Void> deleteProduct(String id) {
//    return productRepo.findById(id)
//            .flatMap(existing ->
//                    productRepo.delete(existing)
//                            .then(searchService.deleteProduct(existing.getId()))
//                            .then(producer.sendEvent(new ProductEvent(EventType.DELETE, existing)).then())
//            );
//}