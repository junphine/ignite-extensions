package de.bwaldvogel.mongo.backend.ignite;

import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.*;
import de.bwaldvogel.mongo.backend.ignite.util.TransformerUtil;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.IllegalOperationException;
import de.bwaldvogel.mongo.exception.InvalidOptionsException;
import de.bwaldvogel.mongo.oplog.Oplog;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.query.FieldsQueryCursor;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cache.query.ScanQuery;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.*;

import javax.cache.Cache;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import static de.bwaldvogel.mongo.backend.Constants.ID_FIELD;

public class IgniteRemoteDatabase extends AbstractMongoDatabase<Object> {

    public static final String DEFAULT_DB_NAME = "default";
	public static final String INDEX_DB_PREFIX = "INDEXES.";
	private static Map<UUID, ClientTransaction> transactionsMap = new ConcurrentHashMap<>();
    private IgniteClient mvStore;
    private IgniteBackend backend;
    final boolean isKeepBinary;
    final boolean isGlobal;

    public static String getCacheName(String databaseName,String collectionName) {
    	if(databaseName.equalsIgnoreCase(DEFAULT_DB_NAME)) {
    		return collectionName;
    	}
    	else {
    		return collectionName;
    	}
    }

    public static String getIndexCacheName(String databaseName,String collectionName,String indexName) {
    	return INDEX_DB_PREFIX  + collectionName + "_" + indexName;
    }

    public IgniteRemoteDatabase(String databaseName, IgniteBackend backend, IgniteClient mvStore, CursorRegistry cursorRegistry) {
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
            IgniteRemoteCollection collection = (IgniteRemoteCollection)resolveCollection(collectionName,true);
            RemotePrimaryKeyIndex<Object> index = new RemotePrimaryKeyIndex<Object>(indexName,collection.dataMap,keys,false);
        	collection.addIndex(index);
        	return null;
    	}
    	if(keys.size()>0) {

            IgniteRemoteCollection collection = (IgniteRemoteCollection)resolveCollection(collectionName,true);
    		//-return new IgniteUniqueIndex(ignite.context(), collection, indexName, keys, sparse);
    	}
    	return null;
    }
    
    @Override
    protected Index<Object> openOrCreateSecondaryIndex(String collectionName, String indexName, List<IndexKey> keys, boolean sparse) {
    	IgniteRemoteCollection collection = (IgniteRemoteCollection)resolveCollection(collectionName,true);
        IgniteClient ignite = (IgniteClient)mvStore;
    	if(keys.size()>0 && keys.get(0).isText() ) {
            Document options = keys.get(0).textOptions();
    		String indexType = options.getString("type");


    	}
    	else if(!keys.isEmpty()) {
            // 普通索引注册进Ignite的SORTED索引（H2 B+Tree）
            //-return new IgniteSortedIndex(ignite.context(),collection,indexName,keys,sparse);
    	}
    	return null;
    }

    @Override
    public QueryResult handleSqlQuery(Document query, int numberToSkip, int numberToReturn) {
        if(query.containsKey("$sql")) {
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

            if(sqlQ.getSql()!=null) {
                // cache does not have table or queryentity
                FieldsQueryCursor<List<?>> cursor = this.getIgniteClient().query(sqlQ);
                QueryResult result = new QueryResult(TransformerUtil.mapListField(cursor).toIterable());
                if(cursor.getColumnsCount()==1 && cursor.getFieldName(0).equals("UPDATED")){
                    result.setQuery(false);
                }
                return result;
            }
        }
        throw new IllegalOperationException("SQL query:"+query);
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
			if(coll instanceof IgniteRemoteCollection) {
                IgniteRemoteCollection collection = (IgniteRemoteCollection) coll;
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
        IgniteRemoteDatabase database = this;
    	String fullCollectionName = getCacheName(databaseName ,collectionName);

        ClientCacheConfiguration cfg = new ClientCacheConfiguration();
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
	        
	        ClientCache<Object, BinaryObject> dataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
	       
	        return new IgniteRemoteCollection(database, collectionName, options, this.cursorRegistry, dataMap);
        }
        else {
        	
	        cfg.setCacheMode(CacheMode.REPLICATED);

            ClientCache<Object, BinaryObject> dataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
	        return new IgniteRemoteCollection(database, collectionName, options, this.cursorRegistry, dataMap);
        }
    }

    @Override
    protected long getStorageSize() {
        long fileSize = 0L;
        return fileSize;
    }

    @Override
    protected long getFileSize() {
        long fileSize = 0;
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

        if(!(collection instanceof IgniteRemoteCollection)){
            throw new java.lang.UnsupportedOperationException("moveCollection for "+collection.getClass());
        }

        IgniteRemoteDatabase oldIgnitDb = (IgniteRemoteDatabase)oldDatabase;
        String oldName = getCacheName(databaseName ,collection.getCollectionName());
        String newName = getCacheName(collection.getDatabaseName(), newCollectionName);
        IgniteRemoteCollection coll = (IgniteRemoteCollection)collection;
        //MongoCollection oldColl = oldDatabase.resolveCollection(newCollectionName, true);
        
        ClientCache<Object, BinaryObject> dataMap = coll.dataMap;
        ClientCacheConfiguration cfg = new ClientCacheConfiguration(dataMap.getConfiguration());
        cfg.setName(newName);
        ClientCache<Object, BinaryObject> newDataMap = mvStore.getOrCreateCache(cfg).withKeepBinary();
       
        ScanQuery<Object, BinaryObject> scan = new ScanQuery<>(null);
   	 
		QueryCursor<Cache.Entry<Object, BinaryObject>>  cursor = dataMap.query(scan);		
	    for (Cache.Entry<Object, BinaryObject> entry: cursor) {	 	    	
	    	//-Document document = objectToDocument(entry.getKey(),entry.getValue(),coll.idField);	    	
	    	newDataMap.put(entry.getKey(), entry.getValue());
	    }
       
	    oldDatabase.unregisterCollection(collection.getCollectionName());
	    collection.renameTo(this, newCollectionName);

        oldIgnitDb.mvStore.destroyCache(coll.getCollectionName());
        //throw new UnsupportedOperationException();
    }
    
    @Override
    public void startTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
        ClientTransaction t = transactionsMap.get(sessId);
    	if(t!=null) {
    		t.close();
    	}
        ClientTransaction tp = this.getIgniteClient().transactions().txStart();
    	transactionsMap.put(sessId, tp);
    }
    
    @Override
    public void commitTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
        ClientTransaction t = transactionsMap.remove(sessId);
    	if(t!=null) {
    		t.commit();
    	}
    }

    @Override
    public void abortTransaction(Document tx){
    	UUID sessId = (UUID)tx.getDocument("lsid").get("id");
        ClientTransaction t = transactionsMap.remove(sessId);
    	if(t!=null) {
    		t.rollback();
    	}
    }

    public IgniteClient getIgniteClient() {
    	return this.mvStore;
    }

}
