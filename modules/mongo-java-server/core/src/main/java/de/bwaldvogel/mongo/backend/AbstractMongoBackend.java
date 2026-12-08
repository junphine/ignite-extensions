package de.bwaldvogel.mongo.backend;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import de.bwaldvogel.mongo.bson.ObjectId;
import de.bwaldvogel.mongo.model.RolePrivileges;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import de.bwaldvogel.mongo.MongoBackend;
import de.bwaldvogel.mongo.MongoCollection;
import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.ServerVersion;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerException;
import de.bwaldvogel.mongo.exception.MongoSilentServerException;
import de.bwaldvogel.mongo.exception.NamespaceExistsException;
import de.bwaldvogel.mongo.exception.NoReplicationEnabledException;
import de.bwaldvogel.mongo.exception.NoSuchCommandException;
import de.bwaldvogel.mongo.oplog.CollectionBackedOplog;
import de.bwaldvogel.mongo.oplog.NoopOplog;
import de.bwaldvogel.mongo.oplog.Oplog;
import de.bwaldvogel.mongo.wire.BsonConstants;
import de.bwaldvogel.mongo.wire.MongoWireProtocolHandler;
import de.bwaldvogel.mongo.wire.message.Message;
import de.bwaldvogel.mongo.wire.message.MongoMessage;
import de.bwaldvogel.mongo.wire.message.MongoQuery;
import io.netty.channel.Channel;

public abstract class AbstractMongoBackend implements MongoBackend {

    protected static final Logger log = LoggerFactory.getLogger(AbstractMongoBackend.class);

    protected static final String OPLOG_COLLECTION_NAME = "oplog.rs";

    static final String ADMIN_DB_NAME = "admin";

    public static AbstractMongoBackend instance = null;

    private final Map<String, MongoDatabase> databases = new ConcurrentHashMap<>();

    private ServerVersion version = ServerVersion.MONGO_5_0;

    private final Clock clock;
    private final Instant started;

    private final CursorRegistry cursorRegistry = new CursorRegistry();

    protected Oplog oplog = NoopOplog.get();

    protected long conversationId = 0;

    private static long counter = 0;

    protected Document topologyVersion = new Document();

    protected AbstractMongoBackend() {
        this(defaultClock());
    }

    protected AbstractMongoBackend(Clock clock) {
        this.started = Instant.now(clock);
        this.clock = clock;
        this.topologyVersion.append("processId",new ObjectId());
        this.topologyVersion.append("counter",counter++);
        instance = this;
    }

    protected static Clock defaultClock() {
        return Clock.systemDefaultZone();
    }

    private MongoDatabase resolveDatabase(Message message) {
        return resolveDatabase(message.getDatabaseName());
    }

    @Override
    public MongoDatabase resolveDatabase(String databaseName) {
        return databases.computeIfAbsent(databaseName, name -> {
            if(databaseName.equals("config")){
                return this.adminDatabase();
            }
            MongoDatabase database = openOrCreateDatabase(databaseName);
            log.info("created database {}", database.getDatabaseName());
            return database;
        });
    }

    @Override
    public Document getServerStatus() {
        Document serverStatus = new Document();
        try {
            serverStatus.put("host", InetAddress.getLocalHost().getHostName());
        } catch (UnknownHostException e) {
            throw new MongoServerException("failed to get hostname", e);
        }
        serverStatus.put("version", version.toVersionString());
        serverStatus.put("process", "mongod");
        serverStatus.put("pid", getProcessId());

        Duration uptime = Duration.between(started, Instant.now(clock));
        serverStatus.put("uptime", Integer.valueOf(Math.toIntExact(uptime.getSeconds())));
        serverStatus.put("uptimeMillis", Long.valueOf(uptime.toMillis()));
        serverStatus.put("localTime", Instant.now(getClock()));

        Document connections = new Document();
        connections.put("current", Integer.valueOf(1));

        serverStatus.put("connections", connections);

        Document metrics = new Document();
        Document cursorMetrics = new Document();
        cursorMetrics.put("timedOut", 0L);

        Document openCursors = new Document();
        openCursors.put("noTimeout", 0L);
        openCursors.put("pinned", 0L);
        openCursors.put("total", (long) cursorRegistry.size());
        cursorMetrics.put("open", openCursors);

        metrics.put("cursor", cursorMetrics);
        serverStatus.put("metrics", metrics);

        Utils.markOkay(serverStatus);

        return serverStatus;
    }

    protected Document getServerDescription(){
        Document response = new Document("ismaster", Boolean.TRUE);
        response.put("maxBsonObjectSize", Integer.valueOf(BsonConstants.MAX_BSON_OBJECT_SIZE));
        response.put("maxWriteBatchSize", Integer.valueOf(MongoWireProtocolHandler.MAX_WRITE_BATCH_SIZE));
        response.put("maxMessageSizeBytes", Integer.valueOf(MongoWireProtocolHandler.MAX_MESSAGE_SIZE_BYTES));
        response.put("maxWireVersion", Integer.valueOf(version.getWireVersion()));
        response.put("minWireVersion", Integer.valueOf(0));
        //add@byron for startSession
        response.put("logicalSessionTimeoutMinutes", Integer.valueOf(30));
        response.put("localTime", Instant.now(clock));
        //-response.append("topologyVersion", topologyVersion);

        Utils.markOkay(response);
        return response;
    }

    private Integer getProcessId() {
        String runtimeName = ManagementFactory.getRuntimeMXBean().getName();
        if (runtimeName.contains("@")) {
            return Integer.valueOf(runtimeName.substring(0, runtimeName.indexOf('@')));
        }
        return Integer.valueOf(0);
    }

    private Document getLog(String argument) {
        log.debug("getLog: {}", argument);
        Document response = new Document();
        switch (argument) {
            case "*":
                response.put("names", List.of("startupWarnings"));
                Utils.markOkay(response);
                break;
            case "startupWarnings":
                response.put("totalLinesWritten", 0);
                response.put("log", new ArrayList<String>());
                Utils.markOkay(response);
                break;
            default:
                throw new MongoSilentServerException("no RamLog named: " + argument);
        }
        return response;
    }

    private Document handleAdminCommand(String command, Document query) {
        if (command.equalsIgnoreCase("listdatabases")) {
            Document response = new Document();
            List<Document> dbs = new ArrayList<>();
            for (String databaseName : listDatabaseNames()) {
                MongoDatabase db = this.resolveDatabase(databaseName);
                Document dbObj = new Document("name", db.getDatabaseName());
                if(!query.getOrDefault("nameOnly",false).equals(Boolean.TRUE)) {
                    dbObj.put("empty", Boolean.valueOf(db.isEmpty()));
                    dbObj.put("sizeOnDisk", db.isEmpty()?0:1);
                }
                dbs.add(dbObj);
            }
            if(!query.getOrDefault("nameOnly",false).equals(Boolean.TRUE)) {
                response.put("totalSize", dbs.size());
                response.put("totalSizeMb", 1024*dbs.size());
            }
            response.put("databases", dbs);
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("find")) {
            String collectionName = (String) query.get(command);
            if (collectionName.equals("$cmd.sys.inprog")) {
                return Utils.firstBatchCursorResponse(collectionName, new Document("inprog", Collections.emptyList()));
            } else {
                throw new NoSuchCommandException(new Document(command, collectionName).toString());
            }
        } else if (command.equalsIgnoreCase("replSetGetStatus")) {
            throw new NoReplicationEnabledException();
        } else if (command.equalsIgnoreCase("getLog")) {
            final Object argument = query.get(command);
            return getLog(argument == null ? null : argument.toString());
        } else if (command.equalsIgnoreCase("renameCollection")) {
            return handleRenameCollection(command, query);
        } else if (command.equalsIgnoreCase("connectionStatus")) {
            Document response = new Document();
            response.append("authInfo", new Document()
                .append("authenticatedUsers", Collections.emptyList())
                .append("authenticatedUserRoles", Collections.emptyList())
            );
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("hostInfo")) {
            return handleHostInfo();
        } else if (command.equalsIgnoreCase("getCmdLineOpts")) {
            return handleGetCmdLineOpts();
        } else if (command.equalsIgnoreCase("getFreeMonitoringStatus")) {
            return handleGetFreeMonitoringStatus();
        } else if (command.equalsIgnoreCase("serverStatus")) {
            return getServerStatus();
        } else if (command.equalsIgnoreCase("setParameter")) {
            Document response = new Document();
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("parameters");
            List<String> keys = query.keySet().stream().filter(k->!k.equals("setParameter")).collect(Collectors.toList());
            for(String key: keys){
                Object data = query.get(key);
                Document doc = new Document("_id",key);
                collection.removeDocument(doc);
                if(data instanceof Document){
                    doc.putAll((Document)data);
                }
                else{
                    doc.append("data",data);
                }
                collection.addDocument(doc);
            }
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("getParameter")) {
            Document response = new Document("featureCompatibilityVersion",new Document("version","3.6"));
            Document selector = new Document(); // all param
            Object param = query.get("getParameter");
            if(param instanceof java.lang.Number) {
                List<String> keys = query.keySet().stream().filter(k->!k.equals("getParameter")).collect(Collectors.toList());
                selector = new Document("_id",new Document("$in",keys)); // all
            }
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("parameters");
            Iterable<Document> list = collection.handleQuery(selector, 0, 1000);
            for(Document p: list) {
                if(p.size()==2 && p.containsKey("data")){
                    response.append(p.get("_id").toString(), p.get("data"));
                }
                else {
                    response.append(p.get("_id").toString(), p);
                }
            }
            Utils.markOkay(response);
            return response;
        } else {
            log.error("unknown query: {}", query);
            throw new NoSuchCommandException(command);
        }
    }


    private Document handleHostInfo() {
        Document response = new Document();
        String osName = System.getProperty("os.name");
        String osVersion = System.getProperty("os.version");
        response.append("os", new Document()
            .append("type", osName)
            .append("version", osVersion)
        );
        response.append("system", new Document()
            .append("currentTime", Instant.now())
            .append("hostname", Utils.getHostName())
            .append("numCores", Runtime.getRuntime().availableProcessors())
            .append("cpuArch", System.getProperty("os.arch"))
        );
        response.append("extra", new Document()
            .append("versionString", osName + " " + osVersion)
            .append("kernelVersion", osVersion));
        Utils.markOkay(response);
        return response;
    }

    private Document handleGetCmdLineOpts() {
        Document response = new Document();
        response.append("argv", Collections.emptyList());
        response.append("parsed", new Document());
        Utils.markOkay(response);
        return response;
    }

    private Document handleGetFreeMonitoringStatus() {
        Document response = new Document();
        response.append("state", "disabled");
        response.append("debug", Map.of("state", "undecided"));
        response.append("message", "Free monitoring is deprecated, refer to 'debug' field for actual status");
        Utils.markOkay(response);
        return response;
    }

    @VisibleForExternalBackends
    protected Set<String> listDatabaseNames() {
        return databases.keySet();
    }

    private Document handleRenameCollection(String command, Document query) {
        final String oldNamespace = query.get(command).toString();
        final String newNamespace = query.get("to").toString();
        boolean dropTarget = Utils.isTrue(query.get("dropTarget"));
        Document response = new Document();

        if (!oldNamespace.equals(newNamespace)) {
            MongoCollection<?> oldCollection = resolveCollection(oldNamespace);
            if (oldCollection == null) {
                throw new MongoServerException("source namespace does not exist");
            }

            String newDatabaseName = Utils.getDatabaseNameFromFullName(newNamespace);
            String newCollectionName = Utils.getCollectionNameFromFullName(newNamespace);
            MongoDatabase oldDatabase = resolveDatabase(oldCollection.getDatabaseName());
            MongoDatabase newDatabase = resolveDatabase(newDatabaseName);
            MongoCollection<?> newCollection = newDatabase.resolveCollection(newCollectionName, false);
            if (newCollection != null) {
                if (dropTarget) {
                    newDatabase.dropCollection(newCollectionName, oplog);
                } else {
                    throw new NamespaceExistsException("target namespace exists");
                }
            }

            newDatabase.moveCollection(oldDatabase, oldCollection, newCollectionName);
        }
        Utils.markOkay(response);
        return response;
    }

    private MongoCollection<?> resolveCollection(String namespace) {
        String databaseName = Utils.getDatabaseNameFromFullName(namespace);
        String collectionName = Utils.getCollectionNameFromFullName(namespace);

        MongoDatabase database = databases.get(databaseName);
        if (database == null) {
            return null;
        }

        return database.resolveCollection(collectionName, false);
    }

    protected abstract MongoDatabase openOrCreateDatabase(String databaseName);

    @Override
    public Document handleCommand(Channel channel, String databaseName, String command, Document query) {
        if (command.equalsIgnoreCase("whatsmyuri")) {
            Document response = new Document();
            InetSocketAddress remoteAddress = (InetSocketAddress) channel.remoteAddress();
            response.put("you", remoteAddress.getAddress().getHostAddress() + ":" + remoteAddress.getPort());
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("ismaster")) {
            return this.getServerDescription();
        } else if (command.equalsIgnoreCase("buildinfo")) {
            Document response = new Document("version", version.toVersionString());
            response.put("versionArray", version.getVersionArray());
            response.put("maxBsonObjectSize", Integer.valueOf(BsonConstants.MAX_BSON_OBJECT_SIZE));
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("serverStatus")) {
            return getServerStatus();
        } else if (command.equalsIgnoreCase("ping")) {
            Document response = new Document();
            Utils.markOkay(response);
            return response;
        } else if (command.equalsIgnoreCase("dropDatabase")) {
            return handleDropDatabase(databaseName);
        } else if (command.equalsIgnoreCase("getMore")) {
            return handleGetMore(databaseName, command, query);
        } else if (command.equalsIgnoreCase("killCursors")) {
            return handleKillCursors(query);
        }
        else if (command.equalsIgnoreCase("usersInfo")) {
            Document response = new Document();
            Document selector = new Document(); // all users
            String $db = (String)query.get("$db");
            if(query.get("usersInfo") instanceof Document) {
                selector = new Document("_id", query.getDocument("usersInfo").get("user"));
            } else if(query.containsKey("filter")){
                selector = query.getDocument("filter");
            }
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("usersInfo");
            Iterable<Document> queryResult = collection.handleQuery(selector, 0, 1000);
            List<Document> documents = new ArrayList<>();
            for (Document document : queryResult) {
                if(!Objects.equals($db,document.get("$db"))){
                    continue;
                }
                documents.add(document);
            }
            if(Boolean.TRUE.equals(query.get("showPrivileges")) || Boolean.TRUE.equals(query.get("showAuthenticationRestrictions"))) {
                for(Document user: documents) {
                    user.append("inheritedRoles", user.get("roles"));
                    user.append("authenticationRestrictions", new ArrayList<Document>());
                    user.append("inheritedPrivileges",getUserPrivileges(user,databaseName));
                }
            }

            response.put("users",documents);
            Utils.markOkay(response);
            return response;
        }
        else if (command.equalsIgnoreCase("createUser")) {
            Document response = new Document("_id", query.get("createUser"));
            query.append("_id", query.get("createUser"));
            query.append("user", query.get("createUser"));
            query.remove("createUser");
            if(!query.containsKey("roles")) {
                query.append("roles",new String[] {"user"});
            }
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("usersInfo");
            collection.addDocument(query);
            Utils.markOkay(response);
            return response;
        }
        else if (command.equalsIgnoreCase("dropUser")) {
            Document response = new Document("_id", query.get("dropUser"));
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("usersInfo");
            collection.removeDocument(response);
            Utils.markOkay(response);
            return response;
        }
        else if (command.equalsIgnoreCase("grantRolesToUser")) {
            Document response = new Document("_id", query.get("grantRolesToUser"));
            MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("usersInfo");
            Iterable<Document> users = collection.handleQuery(response, 0, 1);
            for(Document user: users) {
                user.append("roles", query.get("roles"));
            }
            Utils.markOkay(response);
            return response;
        }
        else if (command.equalsIgnoreCase("getnonce") || command.equalsIgnoreCase("saslStart")) {
           Document emptyStats = new Document()
                   .append("nonce", UUID.randomUUID().toString());
           Utils.markOkay(emptyStats);
           return emptyStats;
        }
        else if (command.equalsIgnoreCase("authenticate")) {
            Document response = authenticate(databaseName, query);
            Utils.markOkay(response);
            return response;
        }
        else if(databaseName!=null){
            MongoDatabase mongoDatabase = resolveDatabase(databaseName);
            Document response = mongoDatabase.handleCommand(channel, command, query, this::resolveDatabase, oplog);
            if(response!=null){
                return response;
            }
        }
        log.debug("##"+command+":{}", query);
        Document response = handleAdminCommand(command, query);
        return response;
    }

    public AbstractMongoDatabase<?> adminDatabase(){
        MongoDatabase db = databases.get("admin");
        if(db ==null) {
            db = resolveDatabase("admin");
        }
        return (AbstractMongoDatabase<?>)db;
    }

    @Override
    public Collection<Document> getCurrentOperations(MongoQuery query) {
        List<Document> ops = new ArrayList<>();
        for(MongoDatabase db: databases.values()){
            AbstractMongoDatabase adb=(AbstractMongoDatabase)db;
            Document op = adb.currentQuery;
            if(op!=null) ops.add(op);
        }
        return ops;
    }

    @Override
    public QueryResult handleQuery(MongoQuery query) {
        return resolveDatabase(query).handleQuery(query);
    }

    @Override
    public void closeCursors(List<Long> cursorIds) {
        cursorIds.forEach(cursorRegistry::remove);
    }

    protected Document handleKillCursors(Document query) {
        List<Long> cursorsKilled = new ArrayList<>();
        List<Long> cursorsNotFound = new ArrayList<>();

        if(query.get("cursors").equals("*") || query.get("cursors").equals("$all")){
            cursorsKilled = cursorRegistry.clear();
        }
        else {
            List<Long> cursorIds = (List<Long>) query.get("cursors");

            for (Long cursorId : cursorIds) {
                if (cursorRegistry.remove(cursorId)) {
                    log.info("Killed cursor {}", cursorId);
                    cursorsKilled.add(cursorId);
                } else {
                    log.info("Cursor {} not found", cursorId);
                    cursorsNotFound.add(cursorId);
                }
            }
        }
        Document response = new Document();
        response.put("cursorsKilled", cursorsKilled);
        response.put("cursorsNotFound", cursorsNotFound);
        Utils.markOkay(response);
        return response;
    }

    protected Document handleGetMore(String databaseName, String command, Document query) {
        MongoDatabase mongoDatabase = resolveDatabase(databaseName);
        String collectionName = (String) query.get("collection");
        long cursorId = ((Number) query.get(command)).longValue();
        int batchSize = ((Number) query.getOrDefault("batchSize", 100)).intValue();
        QueryResult queryResult = handleGetMore(cursorId, batchSize);
        List<Document> nextBatch = queryResult.collectDocuments();
        String fullCollectionName = databaseName + "." + collectionName;
        return Utils.nextBatchCursorResponse(fullCollectionName, nextBatch, queryResult.getCursorId());
    }

    private QueryResult handleGetMore(long cursorId, int numberToReturn) {
        Cursor cursor = cursorRegistry.getCursor(cursorId);
        List<Document> documents = cursor.takeDocuments(numberToReturn);
        if (cursor.isEmpty()) {
            log.debug("Removing empty {}", cursor);
            cursorRegistry.remove(cursor);
        }
        return new QueryResult(documents, cursor.isEmpty() ? EmptyCursor.get().getId() : cursorId);
    }

    protected Document handleDropDatabase(String databaseName) {
        dropDatabase(databaseName);
        Document response = new Document("dropped", databaseName);
        Utils.markOkay(response);
        return response;
    }

    @Override
    public Document handleMessage(MongoMessage message) {
        Channel channel = message.getChannel();
        String databaseName = message.getDatabaseName();
        Document query = message.getDocument();
        String command = query.keySet().iterator().next();
        return handleCommand(channel, databaseName, command, query);
    }

    @Override
    public void dropDatabase(String databaseName) {
        MongoDatabase removedDatabase = databases.remove(databaseName);
        if (removedDatabase != null) {
            removedDatabase.drop(oplog);
        }
    }

    @Override
    public void handleClose(Channel channel) {
        for (MongoDatabase db : databases.values()) {
            db.handleClose(channel);
        }
    }

    @Override
    public void close() {
        log.info("closing {}", this);
        databases.clear();
    }

    @Override
    public MongoBackend version(ServerVersion version) {
        this.version = version;
        return this;
    }

    @Override
    public Clock getClock() {
        return clock;
    }

    @Override
    public void disableOplog() {
        oplog = NoopOplog.get();
    }

    @Override
    public void enableOplog() {
        oplog = createOplog();
    }

    public Oplog getOplog() {  return this.oplog;   }

    protected Oplog createOplog() {
        MongoDatabase localDatabase = resolveDatabase("local");
        MongoCollection<Document> collection = (MongoCollection) localDatabase.resolveCollection(OPLOG_COLLECTION_NAME, false);
        if (collection == null) {
            collection = (MongoCollection) localDatabase.createCollectionOrThrowIfExists(OPLOG_COLLECTION_NAME);
        }
        return new CollectionBackedOplog(this, collection, cursorRegistry);
    }

    protected CursorRegistry getCursorRegistry() {
        return cursorRegistry;
    }
    @Override
    public Document authenticate(String database, Document clientInfo) {
        Document response = new Document();
        response.append("user", clientInfo.get("user"));
        response.append("roles", Arrays.asList("admin"));

        Document selector = new Document();
        selector.append("user", clientInfo.get("user"));
        selector.append("pwd", clientInfo.get("pwd"));
        MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("usersInfo");
        Iterable<Document> users = collection.handleQuery(selector, 0, 1);
        for(Document user: users) {
            response.append("roles", user.get("roles"));
            response.append("_id", user.get("_id"));
        }
        if(users==null) {
            throw new MongoServerException("user authenticate failed!");
        }
        conversationId++;
        response.append("conversationId",conversationId);
        return response;
    }

    public List<Document> getUserPrivileges(Document user,String databaseName){
        List<Document> userPrivileges = new ArrayList<>();
        Document selector = new Document();

        MongoCollection<?> collection = adminDatabase().resolveOrCreateCollection("rolesPrivileges");
        for(Object role: (Iterable)user.get("roles")) {
            selector.append("name", role);
            selector.append("db", databaseName);
            Iterable<Document> rolesPrivileges = collection.handleQuery(selector, 0, 10000);
            for(Document priv:rolesPrivileges) {
                userPrivileges.add(priv);
            }
        }

        // no user privileges set, use default?
        if(userPrivileges.isEmpty()) {
            List<String> defaultActions = Arrays.asList(RolePrivileges.defaultActions);
            AbstractMongoDatabase<?> db = (AbstractMongoDatabase<?>)resolveDatabase(databaseName);
            for(String coll: db.listCollectionNamespaces()) {
                Document resource = new Document();
                resource.append("db", databaseName);
                if(coll.startsWith(databaseName+'.')) {
                    coll = coll.substring(databaseName.length() + 1);
                }
                resource.append("collection", coll);
                Document userPrivilege = new Document();
                userPrivilege.append("name",coll);
                userPrivilege.append("resource",resource);
                userPrivilege.append("actions", defaultActions);
                userPrivileges.add(userPrivilege);
            }
        }
        return userPrivileges;
    }

}
