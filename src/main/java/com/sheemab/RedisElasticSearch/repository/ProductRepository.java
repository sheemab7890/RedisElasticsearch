package com.sheemab.RedisElasticSearch.repository;

import com.sheemab.RedisElasticSearch.model.Product;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface ProductRepository extends ReactiveMongoRepository<Product, String> {
}
