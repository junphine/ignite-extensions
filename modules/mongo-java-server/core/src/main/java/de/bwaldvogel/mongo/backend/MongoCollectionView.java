package de.bwaldvogel.mongo.backend;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.aggregation.Aggregation;
import de.bwaldvogel.mongo.backend.aggregation.stage.MatchStage;
import de.bwaldvogel.mongo.backend.aggregation.stage.ProjectStage;
import de.bwaldvogel.mongo.backend.aggregation.stage.SortStage;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.IllegalOperationException;
import de.bwaldvogel.mongo.oplog.NoopOplog;
import de.bwaldvogel.mongo.oplog.Oplog;

import javax.print.Doc;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class MongoCollectionView<P> implements MongoCollection<P> {
    private final AbstractMongoCollection<P> viewOn;
    private final String collectionName;
    protected final CollectionOptions options;
    protected final CursorRegistry cursorRegistry;
    protected final List<Document> pipeline;
    protected MongoCollectionView(AbstractMongoCollection<P> viewOn, String collectionName,List<Document> pipeline,
                                  CollectionOptions options,
                                  CursorRegistry cursorRegistry) {
        this.viewOn = viewOn;
        this.collectionName = collectionName;
        this.pipeline = pipeline;
        this.options = options;
        this.cursorRegistry = cursorRegistry;
    }

    @Override
    public UUID getUuid() {
        return viewOn.getUuid();
    }

    @Override
    public MongoDatabase getDatabase() {
        return viewOn.getDatabase();
    }

    @Override
    public String getCollectionName() {
        return collectionName;
    }

    @Override
    public void addIndex(Index<P> index) {

    }

    @Override
    public void dropIndex(String indexName) {

    }

    protected Document alterQuery(Document document){
        Document docNew = document.clone();
        for(Document filter: this.pipeline) {
            for(String key: filter.keySet()){
                try {
                    if(key.startsWith("$")) {
                        QueryOperator op = QueryOperator.fromValue(key);
                        docNew.put(key,filter.get(key));
                    }
                    else{
                        docNew.put(key,filter.get(key));
                    }
                }catch(Exception e){

                }
            }
        }
        return docNew;
    }

    protected Document alterDocument(Document document){
        throw new IllegalOperationException("This view collection is read only!");
    }

    @Override
    public  void addDocument(Document document) {
        viewOn.addDocument(alterDocument(document));
    }

    @Override
    public  void addDocuments(Stream<Document> documents) {
        viewOn.addDocuments(documents.map( (doc) -> alterDocument(doc) ));
    }

    @Override
    public  Document findAndModify(Document query) {
        Document docNew = alterQuery(query);
        return viewOn.findAndModify(docNew);
    }

    @Override
    public long count(Document query, int skip, int limit) {
        Document docNew = alterQuery(query);
        return viewOn.count(docNew,skip,limit);
    }

    @Override
    public long count() {
        Document docNew = alterQuery(new Document());
        return viewOn.count(docNew,0,-1);
    }

    @Override
    public List<Index<P>> getIndexes() {
        return new ArrayList<>();
    }

    @Override
    public  QueryResult handleQuery(QueryParameters queryParameters) {
        AbstractMongoDatabase database = (AbstractMongoDatabase)viewOn.getDatabase();
        final Document query;
        final Document orderBy;
        Document querySelector = queryParameters.getQuerySelector();
        if (querySelector.containsKey("$query")) {
            query = querySelector.getDocument("$query");
        } else if (querySelector.containsKey("query")) {
            query = querySelector.getDocument("query");
        } else {
            query = querySelector;
        }

        if (querySelector.containsKey("$orderby")) {
            orderBy = querySelector.getDocument("$orderby");
        } else if (querySelector.containsKey("orderby")) {
            orderBy = querySelector.getDocument("orderby");
        } else {
            orderBy = queryParameters.getSort();
        }

        Document aggQuery = new Document();
        aggQuery.append("query",query);

        Document cursor = new Document("batchSize",queryParameters.getBatchSize());
        cursor.append("limit",queryParameters.getLimit());
        cursor.append("skip",queryParameters.getNumberToSkip());
        aggQuery.append("cursor",cursor);

        Aggregation aggregation = database.getAggregation(this.pipeline,aggQuery,AbstractMongoBackend.instance::resolveDatabase,viewOn, AbstractMongoBackend.instance.oplog);

        if(aggregation.getStages().get(0) instanceof MatchStage){
            MatchStage stage = (MatchStage) aggregation.getStages().get(0);
            stage.getQuery().putAll(query);
        }
        else{
            MatchStage stage = new MatchStage(query,viewOn);
            aggregation.getStages().add(0,stage);
        }

        if(queryParameters.getProjection()!=null && !queryParameters.getProjection().isEmpty()){
            ProjectStage projectStage = new ProjectStage(queryParameters.getProjection());
            aggregation.getStages().add(projectStage);
        }

        if(orderBy!=null && !orderBy.isEmpty()){
            SortStage sortStage = new SortStage(orderBy);
            aggregation.getStages().add(sortStage);
        }

        return viewOn.createQueryResult(aggregation.computeResult(),queryParameters.getBatchSize());
    }

    @Override
    public  Document handleDistinct(Document query) {
        String key = (String) query.get("key");
        Document filter = (Document) query.getOrDefault("query", new Document());
        Set<Object> values = new TreeSet<>(ValueComparator.ascWithoutListHandling());
        QueryParameters queryParameters = new QueryParameters(filter, 0, 0, 0, null);
        QueryResult result = handleQuery(queryParameters);
        for (Document document : result) {
            Object value = Utils.getSubdocumentValueCollectionAware(document, key);
            if (!(value instanceof Missing)) {
                if (value instanceof Collection) {
                    values.addAll((Collection<?>) value);
                } else {
                    values.add(value);
                }
            }
        }

        Document response = new Document("values", values);
        Utils.markOkay(response);
        return response;
    }

    @Override
    public Document getStats() {
        return viewOn.getStats();
    }

    @Override
    public Document validate() {
        return viewOn.validate();
    }

    @Override
    public  Document insertDocuments(List<Document> documents, boolean isOrdered) {
        documents.forEach(doc->alterDocument(doc));
        return viewOn.insertDocuments(documents, isOrdered);
    }

    @Override
    public  long deleteDocuments(Document selector, int limit, Oplog oplog) {
        Document selectorNew = alterQuery(selector);
        return viewOn.deleteDocuments(selectorNew, limit, oplog);
    }

    @Override
    public  Document updateDocuments(Document selector, Document updateQuery, ArrayFilters arrayFilters,
                                                 boolean isMulti, boolean isUpsert, Oplog oplog) {
        Document selectorNew = alterQuery(selector);
        return viewOn.updateDocuments(selectorNew, updateQuery, arrayFilters, isMulti, isUpsert, oplog);
    }

    @Override
    public  void removeDocument(Document document) {
        Document selectorNew = alterQuery(document);
        viewOn.removeDocument(selectorNew);
    }

    @Override
    public  void renameTo(MongoDatabase newDatabase, String newCollectionName) {

    }

    @Override
    public void drop() {

    }

}
