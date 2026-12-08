package de.bwaldvogel.mongo.backend.aggregation.stage;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.backend.DefaultQueryMatcher;
import de.bwaldvogel.mongo.backend.QueryMatcher;
import de.bwaldvogel.mongo.bson.Document;

import java.util.Map;
import java.util.stream.Stream;

/**
 * {'index': 'default', 'limit': 4, 'numCandidates': 40, 'path': 'embedding', 'queryVector': [1.3,2,3,5,6]}
 * if user create two index (text and vector) on one path, can use both index
 */
public class VectorSearchStage extends AbstractLookupStage {
    private final QueryMatcher queryMatcher = new DefaultQueryMatcher();
    private final String indexName; // cache/index name, optional, defaults to "default"
    private String path; // field-to-search
    private Integer limit;

    private Object scoreThreshold;

    private Integer numCandidates;

    private boolean isVector = false;

    private boolean isQueryString = false;

    private Object vector; // knn param
    private String query; // text param
    private Document filter; //pre filter
    private Document score;

    private final MongoCollection<?> collection;

    public VectorSearchStage(Document configuration, MongoCollection<?> collection) {
        this.collection = collection;
        this.indexName = configuration.getOrDefault("index","default").toString();
        this.path = readStringConfigurationProperty(configuration, "path");
        this.limit = readIntegerConfigurationProperty(configuration, "limit",10000);
        this.scoreThreshold = configuration.get("scoreThreshold");
        this.numCandidates = readIntegerConfigurationProperty(configuration, "numCandidates",this.limit*4);
        this.filter = configuration.getDocument("filter");

        if(configuration.containsKey("queryVector")) {
            vector = configuration.get("queryVector");
            this.isVector = true;
        }

        if(configuration.containsKey("queryString")) {
            query = configuration.get("queryString").toString();
            this.isQueryString = true;
        }

        if(vector==null && query==null){
            throw new IllegalArgumentException("queryVector or queryString must be set!");
        }

        if (configuration.containsKey("score")) {
            this.score = configuration.getDocument("score");
        }
    }

    @Override
    public String name() {
        return "$vectorSearch";
    }

    private Document buildQuery(){
        Document queryDoc = new Document();
        int limit = 0;
        if(this.filter!=null){
            limit = this.numCandidates;
        }
        else{
            limit = this.limit;
        }
        if (this.isVector && vector!=null) {
            Document value = new Document("$knnVector",vector).append("$limit",limit).append("$k",this.numCandidates);
            if(this.score!=null) value.append("$score",this.score);
            if(scoreThreshold!=null){
                value.append("$scoreThreshold",scoreThreshold);
            }
            queryDoc.append(path, value);
        }

        if(this.isQueryString && query!=null){
            Document value = new Document("$vectorSearch",query).append("$limit",limit).append("$k",this.numCandidates);
            if(this.score!=null) value.append("$score",this.score);
            if(scoreThreshold!=null){
                value.append("$scoreThreshold",scoreThreshold);
            }
            queryDoc.append(path, value);
        }

        return queryDoc;
    }


    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        Document queryDoc = buildQuery();
        Stream<Document> result = stream.filter(document -> queryMatcher.matches(document, queryDoc));

        if(this.filter!=null && !this.filter.isEmpty()){
            result = result.filter(document -> queryMatcher.matches(document, this.filter));
        }
        return result;
    }
    @Override
    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        Document queryDoc = buildQuery();
        Stream<Document> result = collection.handleQueryAsStream(fillVariables(queryDoc,variables));
        if(this.filter!=null && !this.filter.isEmpty()){
            result = result.filter(document -> queryMatcher.matches(document, this.filter));
        }
        return result;
    }

}
