package de.bwaldvogel.mongo.backend;

import static de.bwaldvogel.mongo.backend.Constants.ID_FIELD;
import static de.bwaldvogel.mongo.backend.Constants.PRIMARY_KEY_INDEX_NAME;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.aggregation.Aggregation;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.IndexNotFoundException;
import de.bwaldvogel.mongo.exception.InvalidNamespaceError;
import de.bwaldvogel.mongo.exception.MongoServerError;
import de.bwaldvogel.mongo.exception.MongoServerException;
import de.bwaldvogel.mongo.exception.MongoSilentServerException;
import de.bwaldvogel.mongo.exception.NamespaceExistsException;
import de.bwaldvogel.mongo.exception.NoSuchCommandException;
import de.bwaldvogel.mongo.oplog.NoopOplog;
import de.bwaldvogel.mongo.oplog.Oplog;
import de.bwaldvogel.mongo.wire.message.MongoQuery;
import io.netty.channel.Channel;

public abstract class AbstractMongoDatabase<P> implements MongoDatabase {

    protected static final String NAMESPACES_COLLECTION_NAME = "system.namespaces";

    protected static final String NAMESPACES_VIEWS_NAME = "system.views";

    protected static final String INDEXES_COLLECTION_NAME = "system.indexes";

    protected static final String SESSIONS_COLLECTION_NAME = "system.sessions";


    protected static final Logger log = LoggerFactory.getLogger(AbstractMongoDatabase.class);

    protected final String databaseName;

    protected final Map<String, MongoCollection<P>> collections = new ConcurrentHashMap<>();

    protected final AtomicReference<MongoCollection<P>> indexes = new AtomicReference<>();

    protected final AtomicReference<MongoCollection<P>> sessions = new AtomicReference<>();

    private final Map<Channel, List<Document>> lastResults = new ConcurrentHashMap<>();

    private List<Document> nsCache = new ArrayList<>();

    private long lastUpdate = 0L;

    private MongoCollection<P> namespaces;

    private MongoCollection<P> views;

    protected final CursorRegistry cursorRegistry;

    volatile  Document currentQuery = null;

    protected AbstractMongoDatabase(String databaseName, CursorRegistry cursorRegistry) {
        this.databaseName = databaseName;
        this.cursorRegistry = cursorRegistry;
    }

    protected void initializeNamespacesAndIndexes() {
        this.namespaces = openOrCreateCollection(NAMESPACES_COLLECTION_NAME, CollectionOptions.withIdField("name"));
        this.views = openOrCreateCollection(NAMESPACES_VIEWS_NAME, CollectionOptions.withIdField("name"));
        this.collections.put(namespaces.getCollectionName(), namespaces);
        this.collections.put(views.getCollectionName(), views);

        if (!namespaces.isEmpty()) {
            for (String name : listCollectionNamespaces()) {
                log.debug("opening {}", name);
                String collectionName = extractCollectionNameFromNamespace(name);
                if(collectionName.startsWith("system.")){
                    continue;
                }
                MongoCollection<P> collection = openOrCreateCollection(collectionName, CollectionOptions.withDefaults());
                collections.put(collectionName, collection);
                addIndex(getPrimaryKeyIndexDescription(collection.getFullName()));
                log.debug("opened collection '{}'", collectionName);
            }

            MongoCollection<P> indexCollection = getOrCreateIndexesCollection();
            for (Document indexDescription : indexCollection.queryAll()) {
                try {
                    Document key = (Document) indexDescription.get("key");
                    if (!isPrimaryKeyIndex(key)) {
                        openOrCreateIndex(indexDescription);
                    }
                }
                catch (MongoServerException e){
                    log.warn("load indexes " + indexDescription ,e);
                }
            }
        }

        if (!views.isEmpty()) {
            for (Document viewDescription : views.queryAll()) {
                try {
                    String name = viewDescription.get("name").toString();
                    if (name.startsWith(this.databaseName+'.')) {
                        String viewOn = viewDescription.get("viewOn").toString();
                        List pipeline = (List)viewDescription.get("pipeline");
                        String collectionName = extractCollectionNameFromNamespace(name);
                        CollectionOptions options = CollectionOptions.fromQuery(viewDescription);
                        createViewOrThrowIfExists(collectionName,viewOn,pipeline,options);
                        log.debug("opened view collection '{}'", collectionName);
                    }
                }
                catch (Exception e){
                    log.warn("load view " + viewDescription ,e);
                }
            }
        }
    }

    @Override
    public final String getDatabaseName() {
        return databaseName;
    }

    @Override
    public String toString() {
        return getClass().getSimpleName() + "(" + getDatabaseName() + ")";
    }

    private Document commandError(Channel channel, String command, Document query) {
        // getlasterror must not clear the last error
        if (command.equalsIgnoreCase("getlasterror")) {
            return commandGetLastError(channel, command, query);
        } else if (command.equalsIgnoreCase("reseterror")) {
            return commandResetError(channel);
        }
        return null;
    }

    @Override
    public Document handleCommand(Channel channel, String command, Document query, DatabaseResolver databaseResolver, Oplog oplog) {
        Document commandErrorDocument = commandError(channel, command, query);
        if (commandErrorDocument != null) {
            return commandErrorDocument;
        }

        clearLastStatus(channel);

        if (command.equalsIgnoreCase("find")) {
            return commandFind(command, query);
        } else if (command.equalsIgnoreCase("insert")) {
            checkTransactionState(query);
            return commandInsert(channel, command, query, oplog);
        } else if (command.equalsIgnoreCase("update")) {
            checkTransactionState(query);
            return commandUpdate(channel, command, query, oplog);
        } else if (command.equalsIgnoreCase("delete")) {
            checkTransactionState(query);
            return commandDelete(channel, command, query, oplog);
        } else if (command.equalsIgnoreCase("create")) {
            return commandCreate(command, query);
        } else if (command.equalsIgnoreCase("createIndexes")) {
            String collectionName = (String) query.get(command);
            return commandCreateIndexes(query, collectionName);
        } else if (command.equalsIgnoreCase("createSearchIndexes")) {
            String collectionName = (String) query.get(command);
            return commandCreateSearchIndexes(query, collectionName);
        } else if (command.equalsIgnoreCase("updateSearchIndex")) {
            String collectionName = (String) query.get(command);
            return commandUpdateSearchIndex(query, collectionName);
        } else if (command.equalsIgnoreCase("count")) {
            return commandCount(command, query);
        } else if (command.equalsIgnoreCase("aggregate")) {
            return commandAggregate(command, query, databaseResolver, oplog);
        } else if (command.equalsIgnoreCase("distinct")) {
            MongoCollection<P> collection = resolveCollection(command, query);
            if (collection == null) {
                Document response = new Document("values", Collections.emptyList());
                Utils.markOkay(response);
                return response;
            } else {
                return collection.handleDistinct(query);
            }
        } else if (command.equalsIgnoreCase("drop")) {
            return commandDrop(query, oplog);
        } else if (command.equalsIgnoreCase("dropIndexes")) {
            String collectionName = (String) query.get(command);
            return commandDropIndexes(collectionName,query);
        } else if (command.equalsIgnoreCase("dropSearchIndex")) {
            String collectionName = (String) query.get(command);
            return commandDropIndexes(collectionName,query);
        } else if (command.equalsIgnoreCase("dbstats")) {
            return commandDatabaseStats();
        } else if (command.equalsIgnoreCase("collstats")) {
            MongoCollection<P> collection = resolveCollection(command, query);
            if (collection == null) {
                Document emptyStats = new Document("capped",false)
                    .append("count", 0L)
                    .append("size", 0L);
                Utils.markOkay(emptyStats);
                return emptyStats;
            } else {
                return collection.getStats();
            }
        } else if (command.equalsIgnoreCase("validate")) {
            MongoCollection<P> collection = resolveCollection(command, query);
            if (collection == null) {
                String collectionName = query.get(command).toString();
                String fullCollectionName = getDatabaseName() + "." + collectionName;
                throw new MongoServerError(26, "NamespaceNotFound", "Collection '" + fullCollectionName + "' does not exist to validate.");
            }
            return collection.validate();
        } else if (command.equalsIgnoreCase("findAndModify")) {
            String collectionName = query.get(command).toString();
            MongoCollection<P> collection = resolveOrCreateCollection(collectionName);
            checkTransactionState(query);
            return collection.findAndModify(query);
        } else if (command.equalsIgnoreCase("listCollections")) {
            return listCollections();
        } else if (command.equalsIgnoreCase("listIndexes")) {
            String collectionName = query.get(command).toString();
            return listIndexes(collectionName);
        }
        else if (command.equalsIgnoreCase("createView")) {
            return commandCreateView(command, query);
        }
        else if (command.equalsIgnoreCase("explain")) {
            return commandExplain(command, query);
        }
        else if (command.equals("triggerInternalException")) {
            throw new NullPointerException("For testing purposes");
        }
        else if (command.equalsIgnoreCase("startSession")) {
            log.debug("startSessions on {} database",databaseName);
            UUID sessId = UUID.randomUUID();
            Document session = new Document("id",sessId);
            Document response = new Document("id",session);
            response.append("timeoutMinutes",30);
            createSession(sessId, query);
            Utils.markOkay(response);
            return response;
        }
        else if (command.equalsIgnoreCase("refreshSessions")) {
            log.debug("refreshSessions on {} database", databaseName);
            Collection<Document> sesses = (Collection)query.get("refreshSessions");
            Document modifyData = new Document();
            modifyData.append("updated",System.currentTimeMillis());
            for(Document sess: sesses) {
                if(getSession((UUID)sess.get("id"))!=null) {
                    getOrCreateSessionCollection().updateDocuments(sess, modifyData, null, false, false, oplog);
                }
            }
            return successResponse();
        }
        else if (command.equalsIgnoreCase("endSessions")) {
            log.debug("endSessions on {} database", databaseName);
            Collection<Document> sesses = (Collection)query.get("endSessions");
            Document modifyData = new Document();
            modifyData.append("created",0);
            for(Document sess: sesses) {
                if(getSession((UUID)sess.get("id"))!=null){
                    getOrCreateSessionCollection().updateDocuments(sess,modifyData,null,false,false,oplog);
                }
            }
            return successResponse();
        }
        else if (command.equalsIgnoreCase("killSessions")) {
            log.debug("killSessions on {} database",databaseName);
            Collection<Document> sesses = (Collection)query.get("endSessions");
            for(Document sess: sesses) {
                dropSession(sess);
            }
            return successResponse();
        }
        else if (command.equalsIgnoreCase("startTransaction")) {
            log.debug("startTransaction on {} database", databaseName);
            Object tx = query.get("startTransaction");
            startTransaction(query);
            return successResponse();
        }
        else if (command.equalsIgnoreCase("commitTransaction")) {
            log.debug("commitTransaction on {} database", databaseName);
            Object tx = query.get("commitTransaction");
            commitTransaction(query);
            return successResponse();
        }
        else if (command.equalsIgnoreCase("abortTransaction")) {
            log.debug("abortTransaction on {} database", databaseName);
            Object tx = query.get("abortTransaction");
            abortTransaction(query);
            return successResponse();
        }
        return null;
    }

    private Document listCollections() {
        long now = System.currentTimeMillis();
        if(nsCache.isEmpty() || lastUpdate < now-60000){
            nsCache.clear();
            List<Document> firstBatch = nsCache;
            for (Document viewDescription : views.queryAll()) {
                String namespace = viewDescription.get("name").toString();
                if (namespace.startsWith(this.databaseName+'.')) {
                    String name = viewDescription.get("name").toString();
                    String collectionName = extractCollectionNameFromNamespace(name);
                    Document collectionDescription = new Document();
                    CollectionOptions options = CollectionOptions.fromQuery(viewDescription);
                    collectionDescription.put("name", collectionName);
                    collectionDescription.put("viewOn", viewDescription.get("viewOn"));
                    collectionDescription.put("pipeline", viewDescription.get("pipeline"));
                    collectionDescription.put("options", options.getOptions());
                    collectionDescription.put("info", new Document("readOnly", true));
                    collectionDescription.put("type", "view");
                    collectionDescription.put("idIndex", getPrimaryKeyIndexDescription(null));
                    firstBatch.add(collectionDescription);
                }
            }
            for (String namespace : listCollectionNamespaces()) {
                if (namespace.startsWith(this.databaseName+'.')) {
                    Document collectionDescription = new Document();
                    Document collectionOptions = new Document();
                    String collectionName = extractCollectionNameFromNamespace(namespace);
                    collectionDescription.put("name", collectionName);
                    collectionDescription.put("options", collectionOptions);
                    collectionDescription.put("info", new Document("readOnly", false));
                    collectionDescription.put("type", "collection");
                    collectionDescription.put("idIndex", getPrimaryKeyIndexDescription(null));
                    firstBatch.add(collectionDescription);
                }
            }
            lastUpdate = now;
        }
        return Utils.firstBatchCursorResponse(getDatabaseName() + ".$cmd.listCollections", nsCache);
    }

    private static Document getPrimaryKeyIndexDescription(String namespace) {
        return getPrimaryKeyIndexDescription(namespace,ID_FIELD);
    }

    private static Document getPrimaryKeyIndexDescription(String namespace,String idField) {
        Document indexDescription = new Document("key", new Document(ID_FIELD, 1))
            .append("name", PRIMARY_KEY_INDEX_NAME);

        if (namespace != null) {
            indexDescription.put("ns", namespace);
        }

        return indexDescription.append("v", 2);
    }

    protected Iterable<String> listCollectionNamespaces() {
        return namespaces.queryAllAsStream()
            .map(document -> document.get("name").toString())
            .filter(name->name.startsWith(this.databaseName+'.'))
            ::iterator;
    }

    private Document listIndexes(String collectionName) {
        MongoCollection<P> indexesCollection = getOrCreateIndexesCollection();
        Stream<Document> indexes = Optional.ofNullable(indexesCollection)
            .map(collection -> collection.handleQueryAsStream(new Document("ns", getFullCollectionNamespace(collectionName))))
            .orElse(Stream.empty())
            .map(indexDescription -> {
                Document clone = indexDescription.clone();
                clone.remove("ns");
                clone.remove("_id");
                return clone;
            });
        return Utils.firstBatchCursorResponse(getDatabaseName() + ".$cmd.listIndexes", indexes);
    }

    protected MongoCollection<P> resolveOrCreateCollection(String collectionName) {
        checkCollectionName(collectionName);
        MongoCollection<P> collection = collections.get(collectionName);
        if (collection != null) {
            return collection;
        } else {
            return createCollection(collectionName, CollectionOptions.withDefaults());
        }
    }

    private Document commandFind(String command, Document query) {
        String collectionName = (String) query.get(command);
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection == null) {
            return Utils.firstBatchCursorResponse(getFullCollectionNamespace(collectionName), Collections.emptyList());
        }
        QueryParameters queryParameters = toQueryParameters(query);
        QueryResult queryResult = collection.handleQuery(queryParameters);
        return toCursorResponse(collection, queryResult);
    }

    private Document commandExplain(String command, Document query) {
        String verbosity = (String) query.getOrDefault("verbosity","queryPlanner");
        Document cmdQuery = query.getDocument(command);
        String collectionName = (String) cmdQuery.get("find");

        Document filter = cmdQuery.getDocument("filter");

        MongoCollection<P> collection = resolveCollection(collectionName, true);

        QueryParameters queryParameters = toQueryParameters(cmdQuery);

        Document winningPlan = new Document();
        winningPlan.append("stage", "IXSCAN");
        winningPlan.append("inputStage", new Document("stage", "COLLSCAN"));

        if(verbosity.equals("queryPlanner")) {
            Document response = new Document();
            Document queryPlanner = new Document("namespace", collection.getFullName());
            queryPlanner.append("plannerVersion", 0);
            queryPlanner.append("indexFilterSet", false);
            queryPlanner.append("parsedQuery", queryParameters.getQuerySelector());

            queryPlanner.append("winningPlan", winningPlan);

            List<Document> rejectedPlans = new ArrayList<Document>();
            queryPlanner.append("rejectedPlans", rejectedPlans);

            response.append("queryPlanner", queryPlanner);

            Utils.markOkay(response);
            return response;
        }
        else {
            long start = System.currentTimeMillis();
            QueryResult queryResult = collection.handleQuery(queryParameters);
            Document response = toCursorResponse(collection, queryResult);
            List results = (List)response.get(collection.getFullName());
            long end = System.currentTimeMillis();
            Document executionStats = new Document("nReturned", results.size());
            executionStats.append("executionTimeMillis",end-start);
            executionStats.append("totalKeysExamined",results.size());
            executionStats.append("totalDocsExamined",results.size());
            executionStats.append("executionStages",winningPlan);

            response.append("executionStats", executionStats);
            return response;
        }
    }

    private static QueryParameters toQueryParameters(Document query) {
        int numberToSkip = ((Number) query.getOrDefault("skip", 0)).intValue();
        int numberToReturn = ((Number) query.getOrDefault("limit", 0)).intValue();
        int batchSize = ((Number) query.getOrDefault("batchSize", 100)).intValue();

        Document querySelector = (Document)query.getOrDefault("filter", new Document());
        Document orderBy = query.getDocument("sort");
        Document projection = query.getDocument("projection");
        return new QueryParameters(querySelector, numberToSkip, numberToReturn, batchSize, projection, orderBy);
    }

    private QueryParameters toQueryParameters(MongoQuery query) {
        int numberToSkip = query.getNumberToSkip();
        int batchSize = query.getNumberToReturn();

        if (batchSize < -1) {
            // actually: request to close cursor automatically
            batchSize = -batchSize;
        }
        return new QueryParameters(query.getQuery(), numberToSkip, query.getNumberToReturn(), batchSize, query.getReturnFieldSelector());
    }

    private Document toCursorResponse(MongoCollection<P> collection, QueryResult queryResult) {
        List<Document> documents = new ArrayList<>();
        for (Document document : queryResult) {
            documents.add(document);
        }
        return Utils.firstBatchCursorResponse(collection.getFullName(), documents, queryResult.getCursorId());
    }

    private Document commandInsert(Channel channel, String command, Document query, Oplog oplog) {
        String collectionName = query.get(command).toString();
        boolean isOrdered = Utils.isTrue(query.get("ordered"));
        log.trace("ordered: {}", isOrdered);

        @SuppressWarnings("unchecked")
        List<Document> documents = (List<Document>) query.get("documents");

        Document result = insertDocuments(channel, collectionName, documents, oplog, isOrdered);
        // odd by true: also mark error as okay
        Utils.markOkay(result);
        return result;
    }

    private Document commandUpdate(Channel channel, String command, Document query, Oplog oplog) {
        clearLastStatus(channel);
        String collectionName = query.get(command).toString();
        boolean isOrdered = Utils.isTrue(query.get("ordered"));
        log.trace("ordered: {}", isOrdered);

        @SuppressWarnings("unchecked")
        List<Document> updates = (List<Document>) query.get("updates");
        long nMatched = 0;
        long nModified = 0;
        Collection<Document> upserts = new ArrayList<>();

        List<Document> writeErrors = new ArrayList<>();

        Document response = new Document();
        for (int i = 0; i < updates.size(); i++) {
            Document updateObj = updates.get(i);
            Document selector = (Document) updateObj.get("q");
            Object u = updateObj.get("u");
            Document update;
            if(u instanceof Document) {
                update = (Document) u;
            }
            else{
                update = new Document();
                List<Document> updateOps = (List<Document>)u;
                int n = 0;
                for(Document d: updateOps){
                    for(String key: d.keySet()) {
                        if (key.startsWith("$")) {
                            if(n==0){
                                update.put(key, d.get(key));
                            }
                            else {
                                update.put(key + "#" + n, d.get(key));
                            }
                            n++;
                        }
                    }
                }
            }

            ArrayFilters arrayFilters = ArrayFilters.parse(updateObj, update);
            boolean multi = Utils.isTrue(updateObj.get("multi"));
            boolean upsert = Utils.isTrue(updateObj.get("upsert"));
            final Document result;
            try {
                result = updateDocuments(collectionName, selector, update, arrayFilters, multi, upsert, oplog);
            } catch (MongoServerException e) {
                writeErrors.add(toWriteError(i, nMatched, e));
                continue;
            }
            if (result.containsKey("upserted")) {
                final Object id = result.get("upserted");
                final Document upserted = new Document("index", i);
                upserted.put(ID_FIELD, id);
                upserts.add(upserted);
            }
            nMatched += ((Number) result.get("n")).longValue();
            nModified += ((Number) result.get("nModified")).longValue();
        }

        response.put("n", nMatched + upserts.size());
        response.put("nModified", nModified);
        if (!upserts.isEmpty()) {
            response.put("upserted", upserts);
        }
        if (!writeErrors.isEmpty()) {
            response.put("writeErrors", writeErrors);
        }
        Utils.markOkay(response);
        putLastResult(channel, response);
        return response;
    }

    private Document commandDelete(Channel channel, String command, Document query, Oplog oplog) {
        String collectionName = query.get(command).toString();
        boolean isOrdered = Utils.isTrue(query.get("ordered"));
        log.trace("ordered: {}", isOrdered);

        @SuppressWarnings("unchecked")
        List<Document> deletes = (List<Document>) query.get("deletes");
        long n = 0;
        for (Document delete : deletes) {
            final Document selector = (Document) delete.get("q");
            final int limit = ((Number) delete.get("limit")).intValue();
            Document result = deleteDocuments(channel, collectionName, selector, limit, oplog);
            Number resultNumber = (Number) result.get("n");
            n += resultNumber.longValue();
        }

        Document response = new Document("n", n);
        Utils.markOkay(response);
        return response;
    }

    private Document commandCreate(String command, Document query) {
        String collectionName = query.get(command).toString();
        if(query.containsKey("viewOn") && query.containsKey("pipeline")){
            return commandCreateView(command,query);
        }

        CollectionOptions collectionOptions = CollectionOptions.fromQuery(query);
        collectionOptions.validate();
        createCollectionOrThrowIfExists(collectionName, collectionOptions);

        Document response = new Document();
        Utils.markOkay(response);
        return response;
    }

    private Document commandCreateView(String command, Document query) {
        String viewOn = query.get("viewOn").toString();
        String viewName = query.get("create").toString();
        List<Document> pipeline = Aggregation.parse(query.get("pipeline"));
        CollectionOptions collectionOptions = CollectionOptions.fromQuery(query);
        collectionOptions.validate();
        MongoCollection<P> collection = createViewOrThrowIfExists(viewName, viewOn, pipeline, collectionOptions);

        if (!isSystemCollection(collection.getCollectionName())) {
            Document viewDesc = new Document("name", collection.getFullName()).append("uuid",collection.getUuid());
            viewDesc.append("viewOn",viewOn);
            viewDesc.append("pipeline",pipeline);
            viewDesc.append("collation",collectionOptions.collation);
            viewDesc.append("indexOptionDefaults",collectionOptions.indexOptionDefaults);
            viewDesc.append("comment",collectionOptions.comment);
            views.addDocument(viewDesc);
        }
        nsCache.clear();
        Document response = new Document();
        Utils.markOkay(response);
        return response;
    }


    @Override
    public MongoCollection<P> createCollectionOrThrowIfExists(String collectionName, CollectionOptions options) {
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection != null) {
            throw new NamespaceExistsException("Collection already exists. NS: " + collection.getFullName());
        }

        return createCollection(collectionName, options);
    }

    public MongoCollection<P> createViewOrThrowIfExists(String collectionName,String viewOn, List<Document> pipeline, CollectionOptions options) {
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection != null) {
            throw new NamespaceExistsException("Collection already exists. NS: " + collection.getFullName());
        }

        MongoCollection<P> viewOnCollection = resolveCollection(viewOn, false);
        if (viewOnCollection == null) {
            throw new InvalidNamespaceError("Source collection not exists. NS: " + viewOnCollection.getFullName());
        }

        collection = new MongoCollectionView<>((AbstractMongoCollection)viewOnCollection,collectionName,pipeline,options,this.cursorRegistry);
        collections.put(collection.getCollectionName(), collection);

        log.info("created view {}", collection.getFullName());
        nsCache.clear();
        return collection;
    }

    private Document commandCreateIndexes(Document query, String collectionName) {
        int indexesBefore = countIndexes();
        boolean createdCollectionAutomatically = false;
        if(!this.collections.containsKey(collectionName)){
            createdCollectionAutomatically = true;
        }
        @SuppressWarnings("unchecked")
        Collection<Document> indexDescriptions = (Collection<Document>) query.get("indexes");
        for (Document indexDescription : indexDescriptions) {
            indexDescription.putIfAbsent("ns", getFullCollectionNamespace(collectionName));
            addIndex(indexDescription);
        }

        int indexesAfter = countIndexes();
        Document response = new Document();
        response.put("createdCollectionAutomatically", createdCollectionAutomatically);
        response.put("numIndexesBefore", indexesBefore);
        response.put("numIndexesAfter", indexesAfter);
        Utils.markOkay(response);
        return response;
    }

    private Document commandCreateSearchIndexes(Document query, String collectionName) {
        List<Document> indexesCreated = new ArrayList<>();
        @SuppressWarnings("unchecked")
        Collection<Document> indexDescriptions = (Collection<Document>) query.get("indexes");
        for (Document desc : indexDescriptions) {
            Document indexDescription = convertAtlasOptionToNative(desc);
            indexDescription.putIfAbsent("ns", getFullCollectionNamespace(collectionName));
            addIndex(indexDescription);
            Document info = new Document("id",indexDescription.get("_id"));
            info.append("name",indexDescription.get("name"));
            indexesCreated.add(info);
        }

        Document response = new Document();
        response.put("indexesCreated", indexesCreated);
        Utils.markOkay(response);
        return response;
    }

    private Document commandUpdateSearchIndex(Document query, String collectionName) {
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection != null) {
            dropIndexes(collection, query);
        }
        @SuppressWarnings("unchecked")
        Document desc = query;
        if (!desc.isEmpty()) {
            Document indexDescription = convertAtlasOptionToNative(desc);
            indexDescription.putIfAbsent("ns", getFullCollectionNamespace(collectionName));
            addIndex(indexDescription);
        }
        Document response = new Document();
        Utils.markOkay(response);
        return response;
    }

    private Document convertAtlasOptionToNative(Document desc){
        Document indexDescription = new Document();
        indexDescription.put("name",desc.get("name"));
        String type = (String)desc.get("type");
        Document definition = desc.getDocument("definition");
        if(type.equals("search")){
            Document fields = definition.getDocument("mappings").getDocument("fields");
            Document key = new Document();
            fields.forEach((f,v)->{
                Document opt = null;
                if(v instanceof Document)
                    opt = (Document)v;
                else
                    opt = new Document("_extend",v);
                opt.append("type","text");
                key.put(f,opt);
            });
            indexDescription.put("key",key);
        }
        else if(type.equals("vectorSearch")){
            Collection fields = (Collection)definition.get("fields");
            Document key = new Document();
            fields.forEach((v)->{
                Document opt = (Document)v;
                String field = (String)opt.get("path");
                if(opt.containsKey("numDimensions"))
                    opt.append("dimensions",opt.getOrDefault("numDimensions",1024));
                key.put(field,opt);
            });
            indexDescription.put("key",key);
        }
        return indexDescription;
    }

    private Document commandDropIndexes(String collectionName,Document query) {
        int nIndexesWas = countIndexes();
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection != null) {
            dropIndexes(collection, query);
        }
        Document response = new Document();
        response.put("nIndexesWas",nIndexesWas);
        Utils.markOkay(response);
        return response;
    }

    private void dropIndexes(MongoCollection<P> collection, Document query) {
        Object index = query.get("index");
        if(index==null){
            index = query.get("name");
        }
        Assert.notNull(index, () -> "Index name must not be null");
        MongoCollection<P> indexCollection = indexes.get();
        if (Objects.equals(index, "*")) {
            for (Document indexDocument : indexCollection.queryAll()) {
                Document indexKeys = (Document) indexDocument.get("key");
                if (!isPrimaryKeyIndex(indexKeys)) {
                    dropIndex(collection, indexDocument);
                }
            }
        } else if (index instanceof String) {
            dropIndex(collection, new Document("name", index));
        } else {
            Document indexKeys = (Document) index;
            Document indexQuery = new Document("key", indexKeys).append("ns", collection.getFullName());
            Document indexToDrop = CollectionUtils.getSingleElement(indexCollection.handleQuery(indexQuery),
                () -> new IndexNotFoundException(indexKeys));
            int numDeleted = dropIndex(collection, indexToDrop);
            Assert.equals(numDeleted, 1, () -> "Expected one deleted document");
        }
    }

    private int dropIndex(MongoCollection<P> collection, Document indexDescription) {
        String indexName = (String) indexDescription.get("name");
        dropIndex(collection, indexName);
        return (int)indexes.get().deleteDocuments(indexDescription, -1);
    }

    protected void dropIndex(MongoCollection<P> collection, String indexName) {
        collection.dropIndex(indexName);
    }

    protected int countIndexes() {
        MongoCollection<P> indexesCollection = indexes.get();
        if (indexesCollection == null) {
            return 0;
        } else {
            return (int)indexesCollection.count();
        }
    }

    private Collection<MongoCollection<P>> collections() {
        return collections.values().stream()
            .filter(collection -> !isSystemCollection(collection.getCollectionName()))
            .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    private Document commandDatabaseStats() {
        Document response = new Document("db", getDatabaseName());
        response.put("collections", Integer.valueOf(collections().size()));

        long storageSize = getStorageSize();
        long fileSize = getFileSize();
        long indexSize = 0;
        long objects = 0;
        long dataSize = 0;
        double averageObjectSize = 0;

        for (MongoCollection<P> collection : collections()) {
            Document stats = collection.getStats();
            objects += ((Number) stats.get("count")).intValue();
            dataSize += ((Number) stats.get("size")).longValue();

            Document indexSizes = (Document) stats.get("indexSizes");
            for (String indexName : indexSizes.keySet()) {
                indexSize += ((Number) indexSizes.get(indexName)).longValue();
            }

        }
        if (objects > 0) {
            averageObjectSize = dataSize / ((double) objects);
        }
        response.put("objects", objects);
        response.put("avgObjSize", averageObjectSize);
        response.put("dataSize", dataSize);
        response.put("storageSize", storageSize);
        response.put("numExtents", Long.valueOf(0));
        response.put("indexes", Long.valueOf(countIndexes()));
        response.put("indexSize", indexSize);
        response.put("fileSize", fileSize);

        Document nsDoc = this.namespaces.getStats();
        Long dataSizeMB = (Long) nsDoc.get("size")/(1024*1024);
        response.put("nsSizeMB", dataSizeMB);
        response.put("nsStats", nsDoc);
        Utils.markOkay(response);
        return response;
    }

    protected abstract long getFileSize();

    protected abstract long getStorageSize();

    private Document commandDrop(Document query, Oplog oplog) {
        String collectionName = query.get("drop").toString();

        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if (collection == null) {
            throw new MongoSilentServerException("ns not found");
        }

        int numIndexes = collection.getNumIndexes();
        dropCollection(collectionName, oplog);
        Document response = new Document();
        response.put("nIndexesWas", Integer.valueOf(numIndexes));
        response.put("ns", collection.getFullName());
        Utils.markOkay(response);
        nsCache.clear();
        return response;
    }

    private Document commandGetLastError(Channel channel, String command, Document query) {
        query.forEach((subCommand, value) -> {
            if (subCommand.equals(command)) {
                return;
            }

            switch (subCommand) {
                case "w":
                    // ignore
                    break;
                case "fsync":
                    // ignore
                    break;
                case "$db":
                    Assert.equals(value, getDatabaseName());
                    break;

            }
        });

        List<Document> results = lastResults.get(channel);

        Document result;
        if (results != null && !results.isEmpty()) {
            result = results.get(results.size() - 1);
            if (result == null) {
                result = new Document();
            }
        } else {
            result = new Document();
            result.put("err", null);
            result.put("n", 0L);
        }
        if (result.containsKey("writeErrors")) {
            @SuppressWarnings("unchecked")
            List<Document> writeErrors = (List<Document>) result.get("writeErrors");
            if (writeErrors.size() == 1) {
                result.putAll(CollectionUtils.getSingleElement(writeErrors));
                result.remove("writeErrors");
            }
        }
        Utils.markOkay(result);
        return result;
    }

    private Document commandResetError(Channel channel) {
        List<Document> results = lastResults.get(channel);
        if (results != null) {
            results.clear();
        }
        Document result = new Document();
        Utils.markOkay(result);
        return result;
    }

    private Document commandCount(String command, Document query) {
        MongoCollection<P> collection = resolveCollection(command, query);
        Document response = new Document();
        Object queryObj = query.get("query");
        if (collection == null) {
            response.put("n", 0L);
        } else if(queryObj instanceof Document) {
            Document queryObject = (Document) query.get("query");
            int limit = getOptionalNumber(query, "limit", -1);
            int skip = getOptionalNumber(query, "skip", 0);
            response.put("n", (collection.count(queryObject, skip, limit)));
        } else {
            int limit = getOptionalNumber(query, "limit", -1);
            int skip = getOptionalNumber(query, "skip", 0);
            response.put("n", (collection.count(new Document(), skip, limit)));
        }
        Utils.markOkay(response);
        return response;
    }

    private Document commandAggregate(String command, Document query, DatabaseResolver databaseResolver, Oplog oplog) {
        String collectionName = query.get(command).toString();
        MongoCollection<P> collection = resolveCollection(collectionName, false);
        if(collection==null && collectionName.equals("1")){
            // no collecion
            collection = this.resolveOrCreateCollection("_tmp_sys_1");
        }
        Object pipelineObject = Aggregation.parse(query.get("pipeline"));
        List<Document> pipeline = Aggregation.parse(pipelineObject);
        if (!pipeline.isEmpty()) {
            Document changeStream = (Document) pipeline.get(0).get("$changeStream");
            if (changeStream != null) {
                Aggregation aggregation = getAggregation(pipeline.subList(1, pipeline.size()), query, databaseResolver, collection, oplog);
                aggregation.validate(query);
                return commandChangeStreamPipeline(query, oplog, collectionName, changeStream, aggregation);
            }
        }

        Aggregation aggregation = getAggregation(pipeline, query, databaseResolver, collection, oplog);
        return Utils.firstBatchCursorResponse(getFullCollectionNamespace(collectionName), aggregation.computeResult());
    }

    public Aggregation getAggregation(List<Document> pipeline, Document query, DatabaseResolver databaseResolver,
                                       MongoCollection<?> collection, Oplog oplog) {
        Aggregation aggregation = Aggregation.fromPipeline(pipeline, databaseResolver, this, collection, oplog);
        aggregation.validate(query);
        return aggregation;
    }

    private Document commandChangeStreamPipeline(Document query, Oplog oplog, String collectionName, Document changeStreamDocument,
                                                 Aggregation aggregation) {
        Document cursorDocument = (Document) query.get("cursor");
        int batchSize = ((Number) query.getOrDefault("batchSize", 100)).intValue();

        String namespace = getFullCollectionNamespace(collectionName);
        Cursor cursor = oplog.createCursor(changeStreamDocument, namespace, aggregation);
        return Utils.firstBatchCursorResponse(namespace, cursor.takeDocuments(batchSize), cursor);
    }

    private int getOptionalNumber(Document query, String fieldName, int defaultValue) {
        Number limitNumber = (Number) query.get(fieldName);
        return limitNumber != null ? limitNumber.intValue() : defaultValue;
    }

    public QueryResult handleSqlQuery(Document query, int numberToSkip, int numberToReturn){
        return new QueryResult(List.of(new Document("UPDATED",0)));
    }

    @Override
    public QueryResult handleQuery(MongoQuery query) {
        try {
            QueryParameters queryParameters = toQueryParameters(query);
            currentQuery = query.getQuery();
            clearLastStatus(query.getChannel());
            if(query.getQuery().containsKey("$sql")){
                return handleSqlQuery(query.getQuery(),queryParameters.getNumberToSkip(),queryParameters.getLimit());
            }
            String collectionName = query.getCollectionName();
            MongoCollection<P> collection = resolveCollection(collectionName, false);
            if (collection == null) {
                return new QueryResult();
            }

            return collection.handleQuery(queryParameters);
        }finally {
            currentQuery = null;
        }
    }

    @Override
    public void handleClose(Channel channel) {
        lastResults.remove(channel);
    }

    protected void clearLastStatus(Channel channel) {
        if(channel==null) return;
        List<Document> results = lastResults.computeIfAbsent(channel, k -> new LimitedList<>(10));
        results.add(null);
    }

    private MongoCollection<P> resolveCollection(String command, Document query) {
        String collectionName = query.get(command).toString();
        return resolveCollection(collectionName, false);
    }

    @Override
    public MongoCollection<P> resolveCollection(String collectionName, boolean throwIfNotFound) {
        checkCollectionName(collectionName);
        MongoCollection<P> collection = collections.get(collectionName);
        if (collection == null && throwIfNotFound) {
            throw new MongoServerException("Collection [" + getFullCollectionNamespace(collectionName) + "] not found.");
        }
        return collection;
    }

    private void checkCollectionName(String collectionName) {
        if (collectionName.length() > Constants.MAX_NS_LENGTH) {
            throw new MongoServerError(10080, "ns name too long, max size is " + Constants.MAX_NS_LENGTH);
        }

        if (collectionName.isEmpty()) {
            throw new MongoServerError(16256, "Invalid ns [" + collectionName + "]");
        }
    }

    @Override
    public boolean isEmpty() {
        return collections.isEmpty();
    }

    private void addNamespace(MongoCollection<P> collection,CollectionOptions options) {
        collections.put(collection.getCollectionName(), collection);
        if (!isSystemCollection(collection.getCollectionName())) {
            Document viewDesc = new Document("name", collection.getFullName()).append("uuid",collection.getUuid());
            if(options!=null) {
                viewDesc.append("collation", options.collation);
                viewDesc.append("indexOptionDefaults", options.indexOptionDefaults);
                viewDesc.append("comment", options.comment);
            }
            namespaces.addDocument(viewDesc);
            nsCache.clear();
        }
    }

    protected void addIndex(Document indexDescription) {
        if (!indexDescription.containsKey("v")) {
            indexDescription.put("v", 2);
        }
        openOrCreateIndex(indexDescription);
    }

    protected MongoCollection<P> getOrCreateIndexesCollection() {
        if (indexes.get() == null) {
            MongoCollection<P> indexCollection = openOrCreateCollection(INDEXES_COLLECTION_NAME, CollectionOptions.withDefaults());
            addNamespace(indexCollection,null);
            indexes.set(indexCollection);
        }
        return indexes.get();
    }

    protected MongoCollection<P> getOrCreateSessionCollection() {
        if (sessions.get() == null) {
            MongoCollection<P> sessionCollection = openOrCreateCollection(SESSIONS_COLLECTION_NAME, CollectionOptions.withIdField("id"));
            addNamespace(sessionCollection,null);
            addIndex(getPrimaryKeyIndexDescription(sessionCollection.getFullName(),"id"));
            sessions.set(sessionCollection);
        }
        return sessions.get();
    }

    public void createSession(UUID sess,Document data) {
        MongoCollection<P> sessionCollection = getOrCreateSessionCollection();
        data.append("id",sess);
        data.append("created",System.currentTimeMillis());
        sessionCollection.addDocument(data);
    }

    public Document getSession(UUID sess) {
        if (sessions.get() == null) {
            return null;
        }
        MongoCollection<P> sessionCollection = getOrCreateSessionCollection();
        Iterable<Document> list = sessionCollection.handleQuery(new Document("id",sess),0,1);
        for(Document s: list){
            return s;
        }
        return null;
    }

    public void dropSession(Document data) {
        if (sessions.get() != null) {
            MongoCollection<P> sessionCollection = getOrCreateSessionCollection();
            sessionCollection.removeDocument(data);
        }
    }

    protected void checkTransactionState(Document query){
        Object startTransaction = query.get("startTransaction");
        if(startTransaction!=null && startTransaction.equals(Boolean.TRUE)){
            this.startTransaction(query);
        }
        Object autoCommit = query.get("autocommit");
        if(autoCommit!=null && autoCommit.equals(Boolean.TRUE)){
            this.commitTransaction(query);
        }
    }


    public void startTransaction(Document tx){

    }

    public void commitTransaction(Document tx){

    }

    public void abortTransaction(Document tx){

    }

    protected String extractCollectionNameFromNamespace(String namespace) {
        Assert.startsWith(namespace, databaseName);
        return namespace.substring(databaseName.length() + 1);
    }

    private void openOrCreateIndex(Document indexDescription) {
        String ns = indexDescription.get("ns").toString();
        if(!ns.startsWith(this.databaseName+".")){
            return;
        }
        String collectionName = extractCollectionNameFromNamespace(ns);
        MongoCollection<P> collection = resolveOrCreateCollection(collectionName);
        Index<P> index = openOrCreateIndex(collectionName, indexDescription);
        MongoCollection<P> indexesCollection = getOrCreateIndexesCollection();
        if (index != null) {
            collection.addIndex(index);
            String indexName = indexDescription.get("name").toString();
            indexDescription.append("_id",ns+'.'+indexName);
            indexesCollection.addDocumentIfMissing(indexDescription);
        }
    }

    private Index<P> openOrCreateIndex(String collectionName, Document indexDescription) {
        String indexName = indexDescription.get("name").toString();
        Document key = (Document) indexDescription.get("key");
        if (isPrimaryKeyIndex(key)) {
            if (!indexName.equals(PRIMARY_KEY_INDEX_NAME)) {
                log.warn("Ignoring primary key index with name '{}'", indexName);
                return null;
            }
            boolean ascending = isAscending(key.get(ID_FIELD));
            Index<P> index = openOrCreateIdIndex(collectionName, indexName, ascending);
            log.info("adding unique _id index for collection {}", collectionName);
            return index;
        } else {
            List<IndexKey> keys = new ArrayList<>();
            for (Entry<String, Object> entry : key.entrySet()) {
                String field = entry.getKey();
                boolean ascending = isAscending(entry.getValue());
                Document textOptions = checkIsTextIndex(entry.getValue());
                keys.add(new IndexKey(field, ascending, textOptions));
            }

            boolean sparse = Utils.isTrue(indexDescription.get("sparse"));
            if (Utils.isTrue(indexDescription.get("unique"))) {
                log.info("adding {} unique index {} for collection {}", sparse ? "sparse" : "non-sparse", keys, collectionName);
                return openOrCreateUniqueIndex(collectionName, indexName, keys, sparse);
            } else {
                return openOrCreateSecondaryIndex(collectionName, indexName, keys, sparse);
            }
        }
    }

    @VisibleForExternalBackends
    protected boolean isPrimaryKeyIndex(Document key) {
        return key.keySet().equals(Set.of(ID_FIELD));
    }

    @VisibleForExternalBackends
    protected Index<P> openOrCreateSecondaryIndex(String collectionName, String indexName, List<IndexKey> keys, boolean sparse) {
        log.warn("adding secondary index with keys {} is not yet implemented. ignoring", keys);
        return new EmptyIndex<>(indexName, keys);
    }

    private static Document checkIsTextIndex(Object keyValue) {
        String type = null;
        if(keyValue instanceof Document) {
            Document def = (Document) keyValue;
            if(def.containsKey("type")) {
                return def;
            }
            return null;
        }
        if(Objects.equals(keyValue, "text") || Objects.equals(keyValue, "autocomplete")){
            return new Document("type","text");
        }
        if(Objects.equals(keyValue, "knnVector") || Objects.equals(keyValue, "vector")){
            return new Document("type","knnVector");
        }
        if(Objects.equals(keyValue, "annVector")){
            return new Document("type","annVector");
        }
        return null;
    }

    private static boolean isAscending(Object keyValue) {
        if(!keyValue.toString().matches("\\d+"))
            return false;
        return Objects.equals(Double.valueOf(keyValue.toString()), Double.valueOf(1.0));
    }

    private Index<P> openOrCreateIdIndex(String collectionName, String indexName, boolean ascending) {
        return openOrCreateUniqueIndex(collectionName, indexName, List.of(new IndexKey(ID_FIELD, ascending)), false);
    }

    protected abstract Index<P> openOrCreateUniqueIndex(String collectionName, String indexName, List<IndexKey> keys, boolean sparse);

    private Document insertDocuments(Channel channel, String collectionName, List<Document> documents, Oplog oplog, boolean isOrdered) {
        clearLastStatus(channel);
        try {
            if (isSystemCollection(collectionName)) {
                throw new MongoServerError(16459, "attempt to insert in system namespace");
            }
            MongoCollection<P> collection = resolveOrCreateCollection(collectionName);
            Document result = collection.insertDocuments(documents, isOrdered);
            List<Document> writeErrors = (List<Document>)result.get("writeErrors");
            oplog.handleInsert(collection.getFullName(), documents);
            if (isOrdered && writeErrors!=null && !writeErrors.isEmpty()) {
                Document writeError = new Document(writeErrors.get(0));
                writeError.put("err", writeError.remove("errmsg"));
                putLastResult(channel, writeError);
            } else {
                result.put("err", null);
                putLastResult(channel, result);
            }
            return result;
        } catch (MongoServerError e) {
            putLastError(channel, e);
            return toWriteError(0, 0,e);
        }
    }

    private Document deleteDocuments(Channel channel, String collectionName, Document selector, int limit, Oplog oplog) {
        clearLastStatus(channel);
        try {
            if (isSystemCollection(collectionName)) {
                throw new InvalidNamespaceError(getFullCollectionNamespace(collectionName));
            }
            MongoCollection<P> collection = resolveCollection(collectionName, false);
            long n;
            if (collection == null) {
                n = 0;
            } else {
                n = collection.deleteDocuments(selector, limit, oplog);
            }
            Document result = new Document("n", n);
            result.append("deletedCount", n);
            putLastResult(channel, result);
            return result;
        } catch (MongoServerError e) {
            putLastError(channel, e);
            throw e;
        }
    }

    private Document updateDocuments(String collectionName, Document selector,
                                     Document update, ArrayFilters arrayFilters,
                                     boolean multi, boolean upsert, Oplog oplog) {

        if (isSystemCollection(collectionName)) {
            throw new MongoServerError(10156, "cannot update system collection");
        }

        MongoCollection<P> collection = resolveOrCreateCollection(collectionName);
        return collection.updateDocuments(selector, update, arrayFilters, multi, upsert, oplog);
    }

    private void putLastError(Channel channel, MongoServerException ex) {
        if(channel==null) return;
        Document error = toError(channel, ex);
        putLastResult(channel, error);
    }

    private Document toWriteError(long index, long n, MongoServerException e) {
        Document error = new Document();
        error.put("n", n);
        error.put("index", index);
        error.put("errmsg", e.getMessageWithoutErrorCode());
        if (e instanceof MongoServerError) {
            MongoServerError err = (MongoServerError) e;
            error.put("code", Integer.valueOf(err.getCode()));
            error.putIfNotNull("codeName", err.getCodeName());
        }
        return error;
    }

    private Document toError(Channel channel, MongoServerException ex) {
        Document error = new Document();
        error.put("err", ex.getMessageWithoutErrorCode());
        if (ex instanceof MongoServerError) {
            MongoServerError err = (MongoServerError) ex;
            error.put("code", Integer.valueOf(err.getCode()));
            error.putIfNotNull("codeName", err.getCodeName());
        }
        error.put("connectionId", channel.id().asShortText());
        return error;
    }

    protected void putLastResult(Channel channel, Document result) {
        if(channel==null) return;
        List<Document> results = lastResults.get(channel);
        // list must not be empty
        Document last = results.get(results.size() - 1);
        Assert.isNull(last, () -> "last result already set: " + last);
        results.set(results.size() - 1, result);
    }

    private MongoCollection<P> createCollection(String collectionName, CollectionOptions options) {
        checkCollectionName(collectionName);
        if (collectionName.contains("$")) {
            throw new MongoServerError(10093, "cannot insert into reserved $ collection");
        }

        MongoCollection<P> collection = openOrCreateCollection(collectionName, options);
        addNamespace(collection,options);

        addIndex(getPrimaryKeyIndexDescription(collection.getFullName()));

        log.info("created collection {}", collection.getFullName());
        return collection;
    }


    protected abstract MongoCollection<P> openOrCreateCollection(String collectionName, CollectionOptions options);

    @Override
    public void drop(Oplog oplog) {
        log.debug("dropping {}", this);
        for (String collectionName : collections.keySet()) {
            if (!isSystemCollection(collectionName)) {
                dropCollection(collectionName, oplog);
            }
        }
        dropCollectionIfExists(INDEXES_COLLECTION_NAME, oplog);
        dropCollectionIfExists(NAMESPACES_COLLECTION_NAME, oplog);
    }

    private void dropCollectionIfExists(String collectionName, Oplog oplog) {
        if (collections.containsKey(collectionName)) {
            dropCollection(collectionName, oplog);
        }
    }

    @Override
    public void dropCollection(String collectionName, Oplog oplog) {
        MongoCollection<P> collection = resolveCollection(collectionName, true);
        dropAllIndexes(collection);
        collection.drop();
        unregisterCollection(collectionName);
        oplog.handleDropCollection(String.format("%s.%s", databaseName, collectionName));
    }

    private void dropAllIndexes(MongoCollection<P> collection) {
        MongoCollection<P> indexCollection = indexes.get();
        if (indexCollection == null) {
            return;
        }
        List<Document> indexesToDrop = new ArrayList<>();
        for (Document index : indexCollection.handleQuery(new Document("ns", collection.getFullName()))) {
            indexesToDrop.add(index);
        }
        for (Document indexToDrop : indexesToDrop) {
            try {
                dropIndex(collection, indexToDrop);
            }
            catch (IndexNotFoundException e){
                log.error("Index not found", e);
            }
        }
    }

    @Override
    public void unregisterCollection(String collectionName) {
        MongoCollection<P> removedCollection = collections.remove(collectionName);
        namespaces.deleteDocuments(new Document("name", removedCollection.getFullName()), 1);
        views.deleteDocuments(new Document("name", removedCollection.getFullName()), 1);
    }

    @Override
    public void moveCollection(MongoDatabase oldDatabase, MongoCollection<?> collection, String newCollectionName) {
        String oldFullName = collection.getFullName();
        oldDatabase.unregisterCollection(collection.getCollectionName());
        collection.renameTo(this, newCollectionName);
        // TODO resolve cast
        @SuppressWarnings("unchecked")
        MongoCollection<P> newCollection = (MongoCollection<P>) collection;
        MongoCollection<P> oldCollection = collections.put(newCollectionName, newCollection);
        Assert.isNull(oldCollection,
            () -> "Failed to register renamed collection. Another collection still existed: " + oldCollection);
        List<Document> newDocuments = new ArrayList<>();
        newDocuments.add(new Document("name", collection.getFullName()).append("uuid",collection.getUuid()));

        indexes.get().updateDocuments(new Document("ns", oldFullName),
            new Document("$set", new Document("ns", newCollection.getFullName())),
            ArrayFilters.empty(), true, false, NoopOplog.get());

        namespaces.insertDocuments(newDocuments, true);
    }

    protected String getFullCollectionNamespace(String collectionName) {
        return getDatabaseName() + "." + collectionName;
    }

    static Document successResponse() {
        Document response = new Document();
        Utils.markOkay(response);
        return response;
    }

    static boolean isSystemCollection(String collectionName) {
        return collectionName.startsWith("system.");
    }

}
