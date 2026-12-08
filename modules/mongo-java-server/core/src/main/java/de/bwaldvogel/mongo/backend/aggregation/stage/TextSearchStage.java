package de.bwaldvogel.mongo.backend.aggregation.stage;

import static java.util.stream.Collectors.toList;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.DefaultQueryMatcher;
import de.bwaldvogel.mongo.backend.QueryMatcher;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.FailedToParseException;

/**
 * https://www.mongodb.com/docs/atlas/atlas-search/text/
 * if user create two index (text and vector) on one path, can use both index
 */
public class TextSearchStage extends AbstractLookupStage {
    private final QueryMatcher queryMatcher = new DefaultQueryMatcher();
    private final String indexName; // cache/index name, optional, defaults to "default"
    private String path; // field-to-search
    private Integer k;

    private Object scoreThreshold;

    private boolean isVector = false;
    // The queryString operator supports querying a combination of indexed fields and values. You can perform text, wildcard, regular expression, fuzzy, and range searches on string fields using the queryString operator.
    private boolean isQueryString = false;
    // simple fullText
    private boolean isText = false;

    private boolean isPhrase = false;

    private boolean isRegex = false;

    private boolean isIn = false;

    private boolean isAutocomplete = false;

    private Object vector; // knn param
    private String query; // text value
    private Document score;

    private String inPath;
    private Object inValue = null;  // in param


    private final MongoCollection<?> collection;

    public TextSearchStage(Document configuration, MongoCollection<?> collection) {
        this.collection = collection;
        this.indexName = configuration.getOrDefault("index","default").toString();

        Document knnBeta = configuration.getDocument("knnBeta");
        if(knnBeta!=null) {
            this.isVector = true;
            this.path = readStringConfigurationProperty(knnBeta, "path");
            if (knnBeta.containsKey("vector")) {
                this.vector = knnBeta.get("vector");
            }
            if (knnBeta.containsKey("text")) {
                this.query = knnBeta.get("text").toString();
            }
            if (knnBeta.containsKey("k")) {
                this.k = readOptionalIntegerConfigurationProperty(knnBeta, "k");
            }
        }

        Document value;
        if(configuration.containsKey("text")) {
            value = configuration.getDocument("text");
            this.isText = true;
        }
        else if(configuration.containsKey("regex")) {
            value = configuration.getDocument("regex");
            this.isRegex = true;
        }
        else if(configuration.containsKey("phrase")) {
            value = configuration.getDocument("phrase");
            this.isPhrase = true;
        }
        else if(configuration.containsKey("autocomplete")) {
            value = configuration.getDocument("autocomplete");
            this.isAutocomplete = true;
        }
        else if(configuration.containsKey("queryString")) {
            value = configuration.getDocument("queryString");
            this.path = readStringConfigurationProperty(value, "defaultPath");
            this.isQueryString = true;
        }
        else{
            throw new IllegalArgumentException("text or queryString must be set!");
        }

        if(value!=null) {
            if (value.containsKey("path")) {
                this.path = readStringConfigurationProperty(value, "path");;
            }
            if (value.containsKey("score")) {
                this.score = value.getDocument("score");
            }
            if (value.containsKey("query")) {
                this.query = value.get("query").toString();
            }
            if (value.containsKey("k")) {
                this.k = readOptionalIntegerConfigurationProperty(value, "k");
            }
        }

        // in operator can use together with text or knnBeta
        if(configuration.containsKey("in")) {
            value = configuration.getDocument("in");
            this.isIn = true;
            this.inPath = readStringConfigurationProperty(value, "path");
            this.inValue = value.get("value");
        }

        this.scoreThreshold = configuration.get("scoreThreshold");
    }

    @Override
    public String name() {
        return "$search";
    }

    private Document buildQuery(){
        Document queryDoc = new Document();
        if(this.isIn){
            Document value = new Document("$in",inValue);
            queryDoc.append(inPath,value);
        }
        if (this.isVector && vector !=null) {
            Document value = new Document("$knnVector",vector).append("$limit",this.k);
            if(this.score!=null) value.append("$score",this.score);
            if(scoreThreshold!=null){
                value.append("$scoreThreshold",scoreThreshold);
            }
            queryDoc.append(path, value);
            return queryDoc;
        }
        else if(query!=null && path!=null){
            if(this.isVector){
                Document value = new Document("$knnVector",query).append("$limit",this.k);
                if(this.score!=null) value.append("$score",this.score);
                if(scoreThreshold!=null){
                    value.append("$scoreThreshold",scoreThreshold);
                }
                queryDoc.append(path, value);
            }
            else if(this.isRegex){
                Document value = new Document("$regex",query).append("$limit",this.k);
                queryDoc.append(path, value);
            }
            else if(this.isAutocomplete){
                Document value = new Document("$search",query).append("$limit",this.k);
                value.append("$op","startWith");
                if(this.score!=null) value.append("$score",this.score);
                if(scoreThreshold!=null){
                    value.append("$scoreThreshold",scoreThreshold);
                }
                queryDoc.append(path, value);
            }
            else if(this.isQueryString){
                Document value = new Document("$search",query).append("$limit",this.k);
                if(this.score!=null) value.append("$score",this.score);
                if(scoreThreshold!=null){
                    value.append("$scoreThreshold",scoreThreshold);
                }
                queryDoc.append(path, value);
            }
            else if(this.isPhrase){
                Document value = new Document("$search",query).append("$limit",this.k);
                value.append("$op","phrase");
                if(this.score!=null) value.append("$score",this.score);
                if(scoreThreshold!=null){
                    value.append("$scoreThreshold",scoreThreshold);
                }
                queryDoc.append(path, value);
            }
            else if(this.isText){
                Document value = new Document("$text",query).append("$limit",this.k);
                if(this.score!=null) value.append("$score",this.score);
                if(scoreThreshold!=null){
                    value.append("$scoreThreshold",scoreThreshold);
                }
                queryDoc.append(path, value);
            }
        }
        else if(query!=null) {
            Document value = new Document("$search",query).append("$limit",this.k);
            if(this.score!=null) value.append("$score",this.score);
            if(scoreThreshold!=null){
                value.append("$scoreThreshold",scoreThreshold);
            }
            queryDoc.append("$text", value);
        }
        return queryDoc;
    }


    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        Document queryDoc = buildQuery();
        return stream.filter(document -> queryMatcher.matches(document, queryDoc));
    }

    @Override
    public Stream<Document> findMatchedDocuments(Map<String, Object> variables) {
        Document queryDoc = buildQuery();
        Stream<Document> linked = collection.handleQueryAsStream(fillVariables(queryDoc,variables));
        return linked;
    }

}
