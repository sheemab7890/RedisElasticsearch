package com.sheemab.RedisElasticSearch.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;
import org.springframework.data.elasticsearch.annotations.Field;
import org.springframework.data.elasticsearch.annotations.FieldType;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Data
@Document(indexName = "products")
public class ProductDocument {

    @Id
    private String id;

    @Field(type = FieldType.Text)   // Full-text searchable
    private String name;

    @Field(type = FieldType.Double) // Correct for range queries
    private Double price;

    @Field(type = FieldType.Keyword) // Better for exact matches (category = "Electronics")
    private String category;

}
