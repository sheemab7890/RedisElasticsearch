package com.sheemab.RedisElasticSearch.service;


import co.elastic.clients.elasticsearch._types.query_dsl.*;
import co.elastic.clients.json.JsonData;
import com.sheemab.RedisElasticSearch.model.ProductDocument;
import lombok.RequiredArgsConstructor;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.ReactiveElasticsearchOperations;
import org.springframework.data.elasticsearch.core.SearchHit;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import java.util.Arrays;


@Service
@RequiredArgsConstructor
public class ElasticQueryService {

    private final ReactiveElasticsearchOperations operations;

    // 1. Match All
    public Flux<ProductDocument> findAll() {
        NativeQuery query = NativeQuery.builder()
                .withQuery(Query.of(q -> q.matchAll(m -> m)))
                .build();

        return operations.search(query, ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 2. Match Query
    public Flux<ProductDocument> matchQuery(String field, String value) {
        Query query = MatchQuery.of(m -> m.field(field).query(value))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 3. Multi-Match Query
    public Flux<ProductDocument> multiMatchQuery(String text, String... fields) {
        Query query = MultiMatchQuery.of(m -> m.query(text).fields(Arrays.asList(fields)))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 4. Term Query
    public Flux<ProductDocument> termQuery(String field, String value) {
        Query query = TermQuery.of(t -> t.field(field).value(value))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 5. Range Query
    public Flux<ProductDocument> rangeQuery(String field, double min, double max) {
        Query rangeQuery = RangeQuery.of(r -> r
                .untyped(u -> u
                        .field(field)
                        .gte(JsonData.of(min))
                        .lte(JsonData.of(max))
                )
        )._toQuery();

        NativeQuery query = NativeQuery.builder()
                .withQuery(rangeQuery)
                .build();

        return operations.search(query, ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 6. Wildcard Query
    public Flux<ProductDocument> wildcardQuery(String field, String pattern) {
        Query query = WildcardQuery.of(w -> w.field(field).value(pattern))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 7. Prefix Query
    public Flux<ProductDocument> prefixQuery(String field, String prefix) {
        Query query = PrefixQuery.of(p -> p.field(field).value(prefix))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 8. Exists Query
    public Flux<ProductDocument> existsQuery(String field) {
        Query query = ExistsQuery.of(e -> e.field(field))._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }

    // 9. Bool Query (must + should + filter)
    public Flux<ProductDocument> boolQuery(String mustField, String mustValue, String shouldField, String shouldValue) {
        Query query = BoolQuery.of(b -> b
                .must(m -> m.match(mm -> mm.field(mustField).query(mustValue)))
                .should(s -> s.match(ms -> ms.field(shouldField).query(shouldValue)))
                .filter(f -> f.range(r -> r
                        .untyped(u -> u
                                .field("price")
                                .gte(JsonData.of(100.0))
                        )
                ))
        )._toQuery();

        return operations.search(NativeQuery.builder().withQuery(query).build(), ProductDocument.class)
                .map(SearchHit::getContent);
    }
}
