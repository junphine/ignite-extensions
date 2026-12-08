package de.bwaldvogel.mongo.backend.aggregation.stage;

import java.util.Map;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.backend.CloseableIterator;
import de.bwaldvogel.mongo.backend.DefaultQueryMatcher;
import de.bwaldvogel.mongo.backend.QueryMatcher;
import de.bwaldvogel.mongo.bson.Document;

public class MatchStage extends AbstractLookupStage implements AggregationStage {
    private final MongoCollection<?> collection;
    private final QueryMatcher queryMatcher = new DefaultQueryMatcher();

    private final Document query;

    public MatchStage(Document query,MongoCollection<?> collection) {
        this.collection = collection;
        this.query = query;
    }

    @Override
    public String name() {
        return "$match";
    }

    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        return stream.filter(document -> queryMatcher.matches(document, getQuery()));
    }

    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        if(collection==null){
            return Stream.empty();
        }
        Stream<Document> linked = collection.handleQueryAsStream(fillVariables(getQuery(),variables));
        return linked;
    }

    public Document getQuery() {
        return query.cloneDeeply();
    }
}
