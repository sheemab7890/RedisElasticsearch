package com.sheemab.RedisElasticSearch.service;

import com.sheemab.RedisElasticSearch.model.Product;
import com.sheemab.RedisElasticSearch.model.ProductDocument;
import com.sheemab.RedisElasticSearch.repository.ProductSearchRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

/**
 * ProductSearchService is responsible for interacting with the Elasticsearch repository.
 *
 * - It converts Product objects (coming from events) into ProductDocument objects
 *   (Elasticsearch-friendly format).
 * - It provides methods to index (save) or delete products in Elasticsearch.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProductSearchService {

    // Spring Data repository for Elasticsearch operations
    private final ProductSearchRepository productSearchRepository;

    /**
     * Index (create or update) a product in Elasticsearch.
     *
     * @param product The incoming domain object (from Redis event).
     * @return Mono<ProductDocument> -> async result of the saved document
     */
    public Mono<ProductDocument> indexProduct(Product product) {
        // Convert domain Product -> Elasticsearch ProductDocument
        ProductDocument doc = new ProductDocument(
                product.getId(),       // unique ID
                product.getName(),     // product name
                product.getPrice(),    // product price
                product.getCategory()  // product category
        );

        // Save (index) into Elasticsearch
        // If doc with same ID exists, it will be updated
        return productSearchRepository.save(doc)
                .doOnSuccess(saved -> log.info("Indexed product with ID {}", saved.getId()))
                .doOnError(error -> log.error("Failed to index product: {}", error.getMessage()));
    }

    /**
     * Delete a product from Elasticsearch by ID.
     *
     * @param id The unique product ID
     * @return Mono<Void> -> async completion signal
     */
    public Mono<Void> deleteProduct(String id) {
        // Remove the document from Elasticsearch
        return productSearchRepository.deleteById(id);
    }
}

