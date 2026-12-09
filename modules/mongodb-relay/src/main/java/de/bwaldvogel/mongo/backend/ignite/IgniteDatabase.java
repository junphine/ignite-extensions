package de.bwaldvogel.mongo.backend.ignite;

import static de.bwaldvogel.mongo.backend.Constants.ID_FIELD;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import javax.cache.Cache;

import com.github.vincentrussell.query.mongodb.sql.converter.MongoDBQueryHolder;
import com.github.vincentrussell.query.mongodb.sql.converter.ParseException;
import com.github.vincentrussell.query.mongodb.sql.converter.QueryConverter;
import de.bwaldvogel.mongo.backend.*;
import de.bwaldvogel.mongo.backend.ignite.util.TransformerUtil;
import de.bwaldvogel.mongo.exception.FailedToParseException;
import de.bwaldvogel.mongo.exception.IllegalOperationException;
import de.bwaldvogel.mongo.exception.InvalidOptionsException;
import org.apache.ignite.DataRegionMetrics;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCache;
import org.apache.ignite.IgniteDataStreamer;
import org.apache.ignite.IgniteTransactions;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.transactions.Transaction;
import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.oplog.Oplog;



public class IgniteDatabase extends AbstractMongoDatabase<Object> {

	public static final String INDEX_DB_PREFIX = "INDEXES.";
	private static Map<UUID,Transaction> transactionsMap = new ConcurrentHashMap<>();
    private Ignite mvStore;
    private IgniteBackend backend;
    final boolean isKeepBinary;
    final boolean isGlobal;
    private boolean collectionsInited = false;
    public static String getCacheName(String databaseName,String collectionName) {
    	if(databaseName.equalsIgnoreCase(IgniteBackend.DEFAULT_DB_NAME)) {
    		return collectionName;
    	}
    	else {
    		return collectionName;
    	}    	
    }
    
    public static String getIndexCacheName(String databaseName,String collectionName,String indexName) {
    	return INDEX_DB_PREFIX  + collectionName + "_" + indexName;
    }

    public IgniteDatabase(String databaseName, IgniteBackend backend, Ignite mvStore,CursorRegistry cursorRegistry) {
        super(databaseName, cursorRegistry);
        this.mvStore = mvStore;
        this.backend = backend;
        this.isKeepBinary = backend.isKeepBinary();
        if(!backend.getCfg().isPartitioned()) {
        	isGlobal = true;
        }
        else {
        	isGlobal = false;
        }
        initializeNamespacesAndIndexes();
        collectionsInited  = true;
    }
    
    @Override
    protected String extractCollectionNameFromNamespace(String namespace) {
        if(namespace.startsWith(databaseName+'.')){
        	return namespace.substring(databaseName.length() + 1);
        }
        return namespace;
    }
    
    @Override
    public MongoCollection<Object> resolveCollection(String collectionName, boolean throwIfNotFound) {        
        MongoCollection<Object> collection = super.resolveCollection(collectionName,false);       
        if (collection != null) {
            return collection;
        } else if(mvStore.cacheNames().contains(collectionName)) {
            return resolveOrCreateCollection(collectionName);
        } else {
        	return super.resolveCollection(collectionName, throwIfNotFound);
        }
    }    
    
    @Override
    protected Index<Object> openOrCreateUniqueIndex(String collectionName,String indexName, List<IndexKey> keys, boolean sparse) {    	
    	if (keys.size()==1 && keys.get(0).getKey().equalsIgnoreCase(ID_FIELD)) {    		
    		IgniteBinaryCollection collection = (IgniteBinaryCollection)resolveCollection(collectionName,true);
    		PrimaryKeyIndex<Object> index = new PrimaryKeyIndex<Object>(indexName,collection.dataMap,keys,false);
        	collection.addIndex(index);
        	return null;
    	}
    	if(keys.size()>0) {
    		IgniteEx ignite = (IgniteEx)mvStore;
    		IgniteBinaryCollection collection = (IgniteBinaryCollection)resolveCollection(collectionName,true);    		
    		return new IgniteUniqueIndex(ignite.context(), collection, indexName, keys, sparse);
    	}
    	return null;
    }
    
    @Override
    protected Index<Object> openOrCreateSecondaryIndex(String collectionName, String indexName, List<IndexKey> keys, boolean sparse) {
    	IgniteBinaryCollection collection = (IgniteBinaryCollection)resolveCollection(collectionName,true);
        IgniteEx ignite = (IgniteEx)mvStore;
    	if(keys.size()>0 && keys.get(0).isText() ) {
            Document options = keys.get(0).textOptions();
    		String indexType = options.getString("type");

    		if("knnVector".equalsIgnoreCase(indexType) || "HNSW".equalsIgnoreCase(indexType) || "annVector".equalsIgnoreCase(indexType)) { // knnVector
                // 向量索引注册进Ignite的VectorQueryIndex，与MongoDB共用同一份索引数据
                String similarity = options.getOrDefault("similarity", "cosine").toString();
                if(similarity.equals("euclidean ")) {
                    return new IgniteVectorIndex(ignite.context(),collection,indexName,keys,sparse);
                }
                return new IgniteKnnVectorIndex(ignite.context(),collection,indexName,keys,sparse);
    		}
            else if("vector".equalsIgnoreCase(indexType)) { // knnVector
                // 使用KB_TREE or BALL_TREE
                return new IgniteVectorIndex(ignite.context(),collection,indexName,keys,sparse);
            }
    		else if("text".equalsIgnoreCase(indexType)) { // text
                // 文本索引注册进Ignite的FullTextQueryIndex（GridLuceneIndex）
                if(collection.textIndex==null) {
                    collection.textIndex = new IgniteTextIndex(ignite.context(), collection, indexName, keys, false);
                }
                else{
                    collection.textIndex.addTextFields(indexName,keys);
                }
                return collection.textIndex;
    		}
            else if("hashed".equalsIgnoreCase(indexType)) { // hashed
                if(collection.textIndex==null) {
                    collection.textIndex = new IgniteTextIndex(ignite.context(), collection, indexName, keys, true);
                }
                else{
                    collection.textIndex.addHashedFields(indexName,keys);
                }
                return collection.textIndex;
            }
            else{
                throw new IllegalArgumentException("IndexType "+ indexType+" is not support!");
            }
    	}
    	else if(!keys.isEmpty()) {
            // 普通索引注册进Ignite的SORTED索引（H2 B+Tree）
            return new IgniteSortedIndex(ignite.context(),collection,indexName,keys,sparse);
    	}
    	return null;
     }

    @Override
    public void drop(Oplog oplog) {
        super.drop(oplog);
        
        List<String> maps = mvStore.cacheNames().stream()
            .filter(name -> 
            	!name.startsWith("system.")          
            )
            //.map(mvStore::openMap)
            .toList();

        for (String cacheName : maps) {
            mvStore.destroyCache(cacheName);
        }
    }
    
    void close() {
    	for( MongoCollection<Object> coll: collections.values()) {
			if(coll instanceof IgniteBinaryCollection) {
				IgniteBinaryCollection collection = (IgniteBinaryCollection) coll;
				collection.close();
			}					
		}
    }

    public static String indexName(List<IndexKey> keys) {
        Assert.notEmpty(keys, () -> "No keys");
        return keys.stream()
            .map(k -> k.getKey())
            .collect(Collectors.joining("_"));
    }
    
    @Override
    protected Iterable<String> listCollectionNamespaces() {
        if(!this.collectionsInited){
            List<String> names = new ArrayList<>();
            MongoCollection<Object> namespaces = openOrCreateCollection(NAMESPACES_COLLECTION_NAME, CollectionOptions.withIdField("name"));
            for (Document collectionDescription : namespaces.queryAll()) {
                String name = collectionDescription.getString("name");
                if (name.startsWith(this.databaseName + '.')) {
                    names.add(name);
                }
            }
            return names;
        }
    	return mvStore.cacheNames().stream().filter(c-> !c.startsWith(INDEX_DB_PREFIX) && !c.startsWith("igfs-internal-"))
    		.map(n->databaseName+'.'+n)
    		.collect(Collectors.toList());
    }
    

    @Override
    protected MongoCollection<Object> openOrCreateCollection(String collectionName, CollectionOptions options) {    	
    	MongoCollection<Object> coll = super.resolveCollection(collectionName, false);
		if(coll!=null) {
			return coll;
		}
        IgniteBackend backend = this.backend;
        IgniteDatabase database = this;
    	String fullCollectionName = getCacheName(databaseName ,collectionName);
    	if(collectionName.startsWith("system.")) {
    		if(!databaseName.equals(IgniteBackend.SYS_DB_NAME)) {
                IgniteRemoteDatabase adminDatabase = (IgniteRemoteDatabase)backend.adminDatabase();
    			MongoCollection<Object> systemColl = adminDatabase.resolveCollection(collectionName, false);
    			if(systemColl==null) {
    				systemColl = adminDatabase.openOrCreateCollection(collectionName,options);
    			}
    			return systemColl;
    		}
    	}
        
    	Ignite mvStore = database.getIgnite();
        CacheConfiguration<Object, BinaryObject> cfg = new CacheConfiguration<>();
        cfg.setName(fullCollectionName);
        
        if(backend.getCfg().isACID()) {
        	cfg.setAtomicityMode(CacheAtomicityMode.TRANSACTIONAL);
        }
        else{
        	cfg.setAtomicityMode(CacheAtomicityMode.ATOMIC);
        }
        
        if(!this.isGlobal) {        	
	       
	        cfg.setCacheMode(CacheMode.PARTITIONED);	       
	        cfg.setBackups(backend.getCfg().getMdlStorageBackups());
	        
	        IgniteCache<Object, BinaryObject> dataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
	       
	        return new IgniteBinaryCollection(database, collectionName, options, this.cursorRegistry, dataMap);
        }
        else {
        	
	        cfg.setCacheMode(CacheMode.REPLICATED);
	        
	        IgniteCache<Object, BinaryObject> dataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
	        return new IgniteBinaryCollection(database, collectionName, options, this.cursorRegistry, dataMap);
        }
    }

    @Override
    public QueryResult handleSqlQuery(Document query, int numberToSkip, int numberToReturn) {
        Object sqlQuery = query.get("$sql");
        SqlFieldsQuery sqlQ;
        if(sqlQuery instanceof String) {
            sqlQ = new SqlFieldsQuery(sqlQuery.toString());
        }
        else if(sqlQuery instanceof Document) {
            Document sqlInfo = (Document)sqlQuery;
            String sql = (String)sqlInfo.get("query");
            sqlQ = new SqlFieldsQuery(sql);
            if(sqlInfo.containsKey("args")) {
                Object args = sqlInfo.get("args");
                if(args instanceof List) {
                    sqlQ.setArgs(((List)args).toArray());
                }
                else {
                    sqlQ.setArgs(args);
                }
            }
            if(sqlInfo.containsKey("schema")) {
                sqlQ.setSchema(sqlInfo.get("schema").toString());
            }
            if(sqlInfo.containsKey("local")) {
                sqlQ.setLocal(sqlInfo.get("local").equals(true));
            }
            if(sqlInfo.containsKey("distributedJoins")) {
                sqlQ.setDistributedJoins(sqlInfo.get("distributedJoins").equals(true));
            }
            if(sqlInfo.containsKey("collocated")) {
                sqlQ.setCollocated(sqlInfo.get("collocated").equals(true));
            }
        }
        else {
            throw new InvalidOptionsException("$sql value must be String or Document!");
        }

        try {
            QueryConverter queryConverter = new QueryConverter.Builder()
                    .sqlString(sqlQ.getSql())
                    .aggregationBatchSize(sqlQ.getPageSize())
                    .aggregationAllowDiskUse(false)
                    .build();
            MongoDBQueryHolder mongoQuery = queryConverter.getMongoQuery();
            String baseTable = mongoQuery.getCollection();
            AbstractMongoCollection collection = (AbstractMongoCollection) this.resolveCollection(baseTable,false);
            String tableName = baseTable;
            if(collection instanceof IgniteBinaryCollection binaryCollection){
                tableName = binaryCollection.getTableName();
            }
            if(tableName!=null && tableName.equalsIgnoreCase(baseTable)) {
                // cache does not have table or queryentity
                IgniteEx ignite = (IgniteEx)this.getIgnite();
                FieldsQueryCursor<List<?>> cursor = ignite.context().query().querySqlFields(sqlQ,this.isKeepBinary);
                QueryResult result = new QueryResult(TransformerUtil.mapListField(cursor).toIterable());
                if(cursor.getColumnsCount()==1 && cursor.getFieldName(0).equals("UPDATED")){
                    result.setQuery(false);
                }
                return result;
            }
            else {
                SQLQueryRunner runner = new SQLQueryRunner(queryConverter);
                CloseableIterator<de.bwaldvogel.mongo.bson.Document> documents;
                if(baseTable.toLowerCase().startsWith("information_schema.") || baseTable.toLowerCase().startsWith("system.")) {
                    documents = runner.run(IgniteBackend.instance.adminDatabase());
                }
                else{
                    documents = runner.run(this);
                }

                QueryResult result = new QueryResult(documents.toIterable());
                if(queryConverter.getMongoQuery().getUpdateSet()!=null){
                    result.setQuery(false);
                }
                return result;
            }
        } catch (ParseException e) {
            throw new FailedToParseException(e.getMessage());
        } catch (Exception e) {
            throw new IllegalOperationException(e.getMessage());
        }
    }

    @Override
    protected long getStorageSize() {
        long fileSize = 0;
        Collection<DataRegionMetrics> fileStores = mvStore.dataRegionMetrics();
        for (DataRegionMetrics fileStore:fileStores) {
            try {
                fileSize += fileStore.getTotalAllocatedSize();
            } catch (Exception e) {
                throw new RuntimeException("Failed to calculate Total Allocated Size", e);
            }
        }
        return fileSize;
    }

    @Override
    protected long getFileSize() {
        long fileSize = 0;
    	Collection<DataRegionMetrics> fileStores = mvStore.dataRegionMetrics();
        for (DataRegionMetrics fileStore:fileStores) {
            try {
                fileSize += fileStore.getTotalUsedSize();
            } catch (Exception e) {
                throw new RuntimeException("Failed to calculate Total Used Size", e);
            }
        }
        return fileSize;
    }

    @Override
    public void dropCollection(String collectionName,Oplog oplog) {
        super.dropCollection(collectionName,oplog);

        String fullCollectionName = getCacheName(databaseName ,collectionName);
        List<String> maps = mvStore.cacheNames().stream()
                .filter(name -> 
	                name.equals(fullCollectionName)  
	                ||  name.startsWith(getIndexCacheName(databaseName,collectionName,""))                 
                )              
                .toList();
       
        for (String cacheName : maps) {
        	if(!cacheName.startsWith("system.")) {
        		mvStore.destroyCache(cacheName);
                this.collections.remove(cacheName);
        	}            
        }
        this.collections.remove(collectionName);
    }

    @Override
    public void moveCollection(MongoDatabase oldDatabase, MongoCollection<?> collection, String newCollectionName) {
    	
        if(collection.getNumIndexes()>1) {
        	super.moveCollection(oldDatabase, collection, newCollectionName);
        	return;
        }
        IgniteDatabase oldIgnitDb = (IgniteDatabase)oldDatabase;
        String oldName = getCacheName(databaseName ,collection.getCollectionName());
        String newName = getCacheName(collection.getDatabaseName(), newCollectionName);
        IgniteBinaryCollection coll = (IgniteBinaryCollection)collection;
        //MongoCollection oldColl = oldDatabase.resolveCollection(newCollectionName, true);
        
        IgniteCache<Object, BinaryObject> dataMap = coll.dataMap;
        CacheConfiguration<Object, BinaryObject> cfg = new CacheConfiguration<>(dataMap.getConfiguration(CacheConfiguration.class));
        cfg.setName(newName);
        IgniteCache<Object, BinaryObject> newDataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
       
        ScanQuery<Object, BinaryObject> scan = new ScanQuery<>(null);
   	 
		QueryCursor<Cache.Entry<Object, BinaryObject>>  cursor = dataMap.query(scan);		
	    for (Cache.Entry<Object, BinaryObject> entry: cursor) {	 	    	
	    	//-Document document = objectToDocument(entry.getKey(),entry.getValue(),coll.idField);	    	
	    	newDataMap.put(entry.getKey(), entry.getValue());
	    }
       
	    oldDatabase.unregisterCollection(collection.getCollectionName());
	    collection.renameTo(this, newCollectionName);
	    
	    dataMap.close();
	    dataMap.destroy();
        //throw new UnsupportedOperationException();
    }
    
    @Override
    public void startTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
    	Transaction t = transactionsMap.get(sessId);
    	if(t!=null) {
    		t.close();
    	}
    	IgniteTransactions tp = this.getIgnite().transactions();
    	t =  tp.txStart();
    	transactionsMap.put(sessId, t);
    }
    
    @Override
    public void commitTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
    	Transaction t = transactionsMap.remove(sessId);
    	if(t!=null) {
    		t.commit();
    	}
    }

    @Override
    public void abortTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
    	Transaction t = transactionsMap.remove(sessId);
    	if(t!=null) {
    		t.rollback();
    	}
    }   
    
    public Ignite getIgnite() {
    	return this.mvStore;
    }	

}
