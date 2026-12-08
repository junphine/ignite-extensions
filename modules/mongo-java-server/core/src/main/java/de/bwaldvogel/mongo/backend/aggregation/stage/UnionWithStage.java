package de.bwaldvogel.mongo.backend.aggregation.stage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.DatabaseResolver;
import de.bwaldvogel.mongo.backend.Utils;
import de.bwaldvogel.mongo.backend.aggregation.Aggregation;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.FailedToParseException;
import de.bwaldvogel.mongo.exception.TypeMismatchException;
import de.bwaldvogel.mongo.oplog.Oplog;

public class UnionWithStage implements AggregationStage {

    private static final String COLL_FIELD = "coll";
    private static final String PIPELINE_FIELD = "pipeline";
    private static final String DOCUMENTS_STAGE = "$documents";
    private static final String DOCUMENTS_COLLECTION = "$documents";

    private static final Set<String> CONFIGURATION_KEYS;

    static {
        CONFIGURATION_KEYS = new HashSet<>();
        CONFIGURATION_KEYS.add(COLL_FIELD);
        CONFIGURATION_KEYS.add(PIPELINE_FIELD);
    }

    private final DatabaseResolver databaseResolver;
    private final MongoDatabase database;
    private final Oplog oplog;
    private final MongoCollection<?> collection;
    private final List<Document> pipeline;
    private final List<Document> documents;

    public UnionWithStage(Object configuration, MongoDatabase database, DatabaseResolver databaseResolver,
                          Oplog oplog) {
        this.database = database;
        this.databaseResolver = databaseResolver;
        this.oplog = oplog;

        if (configuration instanceof String collectionName) {
            this.collection = database.resolveCollection(collectionName, false);
            this.pipeline = Collections.emptyList();
            this.documents = null;
        } else if (configuration instanceof Document configurationDocument) {
            ensureAllConfigurationPropertiesAreKnown(configurationDocument);
            Object collectionName = configurationDocument.get(COLL_FIELD);
            if (collectionName != null && !(collectionName instanceof String)) {
                throw new TypeMismatchException("'" + COLL_FIELD + "' option to $unionWith must be a string, "
                    + "but was type " + Utils.describeType(collectionName));
            }

            Object pipelineObject = configurationDocument.get(PIPELINE_FIELD);
            List<Document> unionPipeline = pipelineObject == null
                ? Collections.emptyList()
                : Aggregation.parse(pipelineObject);

            if (isDocumentsPipeline(unionPipeline)) {
                this.collection = null;
                this.documents = readDocuments(unionPipeline.get(0));
                this.pipeline = new ArrayList<>(unionPipeline.subList(1, unionPipeline.size()));
            } else {
                if (collectionName == null) {
                    throw new FailedToParseException(
                        "$unionWith requires a 'coll' field or a pipeline starting with $documents");
                }
                if (DOCUMENTS_COLLECTION.equals(collectionName)) {
                    throw new FailedToParseException(
                        "$unionWith with 'coll: \"$documents\"' requires a pipeline starting with $documents");
                }
                this.collection = database.resolveCollection((String) collectionName, false);
                this.pipeline = unionPipeline;
                this.documents = null;
            }
        } else {
            throw new TypeMismatchException("$unionWith stage specification must be a collection name or an object, "
                + "but was type " + Utils.describeType(configuration));
        }
    }

    private void ensureAllConfigurationPropertiesAreKnown(Document configuration) {
        for (String name : configuration.keySet()) {
            if (!CONFIGURATION_KEYS.contains(name)) {
                throw new FailedToParseException("unknown argument to $unionWith: " + name);
            }
        }
    }

    private static boolean isDocumentsPipeline(List<Document> pipeline) {
        return !pipeline.isEmpty() && pipeline.get(0).containsKey(DOCUMENTS_STAGE);
    }

    private static List<Document> readDocuments(Document documentsStage) {
        if (documentsStage.size() != 1) {
            throw new FailedToParseException("A pipeline stage specification object must contain exactly one field.");
        }
        Object value = documentsStage.get(DOCUMENTS_STAGE);
        if (!(value instanceof List)) {
            throw new TypeMismatchException("$documents requires an array, but was type "
                + Utils.describeType(value));
        }
        List<Document> documents = new ArrayList<>();
        for (Object document : (List<?>) value) {
            if (!(document instanceof Document)) {
                throw new TypeMismatchException("Each element of the $documents array must be an object");
            }
            documents.add(((Document) document).clone());
        }
        return documents;
    }

    @Override
    public String name() {
        return "$unionWith";
    }

    @Override
    public Stream<Document> apply(Stream<Document> stream) {
        return Stream.concat(stream, unionDocuments());
    }

    private Stream<Document> unionDocuments() {
        Stream<Document> source;
        if (documents != null) {
            source = documents.stream().map(Document::clone);
        } else if (collection != null) {
            source = collection.queryAllAsStream();
        } else {
            return Stream.empty();
        }
        if (pipeline.isEmpty()) {
            return source;
        }
        MongoCollection<?> sourceCollection = documents != null ? null : collection;
        Aggregation aggregation = Aggregation.fromPipeline(pipeline, databaseResolver, database, sourceCollection,
            oplog);
        return aggregation.runStagesAsStream(source);
    }
}
