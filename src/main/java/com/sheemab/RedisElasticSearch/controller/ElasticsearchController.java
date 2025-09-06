package com.sheemab.RedisElasticSearch.controller;


import com.sheemab.RedisElasticSearch.model.ProductDocument;
import com.sheemab.RedisElasticSearch.service.ElasticQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/search")
@RequiredArgsConstructor
@Tag(name = "Elasticsearch Queries", description = "Reactive search operations using Elasticsearch")
public class ElasticsearchController {

    private final ElasticQueryService service;

    @GetMapping("/all")
    @Operation(summary = "Match All", description = "Returns all documents in the index.")
    public Flux<ProductDocument> findAll() {
        return service.findAll();
    }

    @GetMapping("/match")
    @Operation(summary = "Match Query", description = "Performs a match query on a single field.")
    public Flux<ProductDocument> matchQuery(
            @RequestParam String field,
            @RequestParam String value) {
        return service.matchQuery(field, value);
    }

    @GetMapping("/multi-match")
    @Operation(summary = "Multi Match Query", description = "Search across multiple fields.")
    public Flux<ProductDocument> multiMatchQuery(
            @RequestParam String text,
            @RequestParam String[] fields) {
        return service.multiMatchQuery(text, fields);
    }

    @GetMapping("/term")
    @Operation(summary = "Term Query", description = "Exact match on keyword fields.")
    public Flux<ProductDocument> termQuery(
            @RequestParam String field,
            @RequestParam String value) {
        return service.termQuery(field, value);
    }

    @GetMapping("/range")
    @Operation(summary = "Range Query", description = "Filter documents based on numeric range.")
    public Flux<ProductDocument> rangeQuery(
            @RequestParam String field,
            @RequestParam double min,
            @RequestParam double max) {
        return service.rangeQuery(field, min, max);
    }

    @GetMapping("/wildcard")
    @Operation(summary = "Wildcard Query", description = "Perform wildcard pattern matching.")
    public Flux<ProductDocument> wildcardQuery(
            @RequestParam String field,
            @RequestParam String pattern) {
        return service.wildcardQuery(field, pattern);
    }

    @GetMapping("/prefix")
    @Operation(summary = "Prefix Query", description = "Searches documents where field starts with given prefix.")
    public Flux<ProductDocument> prefixQuery(
            @RequestParam String field,
            @RequestParam String prefix) {
        return service.prefixQuery(field, prefix);
    }

    @GetMapping("/exists")
    @Operation(summary = "Exists Query", description = "Find documents where field exists.")
    public Flux<ProductDocument> existsQuery(
            @RequestParam String field) {
        return service.existsQuery(field);
    }

    @GetMapping("/bool")
    @Operation(summary = "Bool Query", description = "Combines must, should and filter clauses.")
    public Flux<ProductDocument> boolQuery(
            @RequestParam String mustField,
            @RequestParam String mustValue,
            @RequestParam String shouldField,
            @RequestParam String shouldValue) {
        return service.boolQuery(mustField, mustValue, shouldField, shouldValue);
    }
}
