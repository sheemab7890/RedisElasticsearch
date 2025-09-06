package com.sheemab.RedisElasticSearch.repository;

import com.sheemab.RedisElasticSearch.model.ProductDocument;
import org.springframework.data.elasticsearch.repository.ReactiveElasticsearchRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface ProductSearchRepository extends ReactiveElasticsearchRepository<ProductDocument, String> {
}
