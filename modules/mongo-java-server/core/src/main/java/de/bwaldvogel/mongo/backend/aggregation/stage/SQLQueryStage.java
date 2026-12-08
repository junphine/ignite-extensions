package de.bwaldvogel.mongo.backend.aggregation.stage;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.backend.DefaultQueryMatcher;
import de.bwaldvogel.mongo.backend.QueryMatcher;
import de.bwaldvogel.mongo.bson.Document;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * {'schema': 'default', 'limit': 4, 'query': 'select * from table'}
 * if user create two index (text and vector) on one path, can use both index
 */
public class SQLQueryStage extends AbstractLookupStage {
    private final MongoCollection<?> collection;
    private final QueryMatcher queryMatcher = new DefaultQueryMatcher();

    private final Document query;

    public SQLQueryStage(Document query,MongoCollection<?> collection) {
        this.collection = collection;
        this.query = query;
    }

    @Override
    public String name() {
        return "$sql";
    }

    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        List<Document> result = collection.handleQueryAsStream(buildQuery()).collect(Collectors.toList());
        return stream.filter(document -> {
            for(Document query:result) {
                if(queryMatcher.matches(document, query)){
                    return true;
                }
            }
            return false;
        });
    }

    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        Stream<Document> linked = collection.handleQueryAsStream(fillVariables(buildQuery(),variables));
        return linked;
    }

    public Document buildQuery() {
        return new Document("$sql",query);
    }

}
