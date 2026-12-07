package de.bwaldvogel.mongo.backend.ignite;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import de.bwaldvogel.mongo.bson.ObjectId;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.ClientException;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.util.IgniteExceptionRegistry;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.mongo.MongoPluginConfiguration;
import org.apache.ignite.plugin.PluginConfiguration;

import de.bwaldvogel.mongo.MongoDatabase;
import de.bwaldvogel.mongo.backend.AbstractMongoBackend;
import de.bwaldvogel.mongo.bson.Document;
import de.bwaldvogel.mongo.exception.MongoServerException;
import org.apache.ignite.spi.discovery.tcp.ipfinder.DiscoveryInfoService;

public class IgniteBackend extends AbstractMongoBackend {
    public static final String SYS_DB_NAME = "admin";
    public static final String DEFAULT_DB_NAME = "default";

    private final IgniteRemoteDatabase admin; // admin store
    
    private MongoPluginConfiguration cfg;
    
    private boolean isKeepBinary = true;


    public static IgniteBackend inMemory(int port) {
        IgniteConfiguration cfg = new IgniteConfiguration();
        cfg.setIgniteInstanceName("testdb");
        cfg.setLocalHost("127.0.0.1");

        MongoPluginConfiguration mongoCfg = new MongoPluginConfiguration();
        mongoCfg.setPort(port);
        //cfg.setPluginConfigurations(mongoCfg);

        Ignite main = Ignition.getOrStart(cfg);
        return new IgniteBackend(main,mongoCfg);
    }


    public IgniteBackend(Ignite mvStore) {
        var igniteCfg = mvStore.configuration();

        if (igniteCfg.getPluginConfigurations() != null) {
            for (PluginConfiguration pluginCfg : igniteCfg.getPluginConfigurations()) {
                if (pluginCfg instanceof MongoPluginConfiguration) {
                    cfg = (MongoPluginConfiguration)pluginCfg;
                    setKeepBinary(cfg.isWithBinaryStorage());
                    break;
                }
            }
        }
        if(cfg==null){
            cfg = new MongoPluginConfiguration();
        }
        this.admin = openAdminStore(SYS_DB_NAME,clientConfiguration(mvStore));
    }

    public IgniteBackend(Ignite mvStore,MongoPluginConfiguration cfg) {
        this.cfg = cfg;
        setKeepBinary(cfg.isWithBinaryStorage());
        this.admin = openAdminStore(SYS_DB_NAME,clientConfiguration(mvStore));
    }

    public IgniteBackend(ClientConfiguration clientCfg,MongoPluginConfiguration cfg) {
        this.cfg = cfg;
        this.admin = openAdminStore(SYS_DB_NAME,clientCfg);
    }

    private IgniteRemoteDatabase openAdminStore(String dbName,ClientConfiguration cfg) {
        if (cfg==null) {
            cfg = clientConfiguration(null);
        }
        try {
            IgniteClient client = Ignition.startClient(cfg);
            IgniteRemoteDatabase admin = new IgniteRemoteDatabase(dbName, this, client, this.getCursorRegistry());

            return admin;
        }
        catch (ClientException e){
            log.error("Failed to create ignite client: " + cfg, e);
            return null;
        }
    }

    private ClientConfiguration clientConfiguration(Ignite mvStore){
        ClientConfiguration cfg = new ClientConfiguration();
        cfg.setAddresses("127.0.0.1:10800");
        cfg.setClusterDiscoveryEnabled(false);
        String masterUrl = "http://127.0.0.1:3000";
        String accountToken = "e8c75c17-da62-4fb0-ab77-dceb941909fc";
        if(mvStore!=null && mvStore.configuration().getDiscoverySpi() instanceof org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi tcpSpi){
            if(tcpSpi.getIpFinder() instanceof org.apache.ignite.spi.discovery.tcp.ipfinder.TcpDiscoveryWebConsoleServerIpFinder ipFinder){
                masterUrl = ipFinder.getMasterUrl();
                accountToken = ipFinder.getAccountToken();
            }
        }

        try {
            DiscoveryInfoService discClient = new DiscoveryInfoService(masterUrl,accountToken,60000);

            JsonArray resp = discClient.getClusterProperties(SYS_DB_NAME);
            for(int i=0;i<resp.size();i++) {
                JsonObject st = resp.getJsonObject(i);
                if (st.isEmpty())
                    continue;

                Integer port = st.getInteger("clientListenerPort");
                if(port!=null) {
                    URL url = new URL(masterUrl);
                    cfg.setAddresses(url.getHost()+":"+port);
                    break;
                }

            }
        } catch (IOException | InterruptedException e) {
            log.error("Failed to get addresses entry: " + SYS_DB_NAME, e);
        }
        return cfg;
    }

    @Override
    protected MongoDatabase openOrCreateDatabase(String databaseName) {
    	String gridName = databaseName;
    	if(databaseName!=null && databaseName.equalsIgnoreCase(DEFAULT_DB_NAME)) {
    		gridName = null;
    		databaseName = DEFAULT_DB_NAME;
    	}
    	else if(databaseName==null || databaseName.isEmpty()) {
    		gridName = null;
    		databaseName = DEFAULT_DB_NAME;
    	}
        else if(databaseName.equalsIgnoreCase(SYS_DB_NAME)){
            return admin;
        }
    	
    	try {
	    	Ignite mvStore = Ignition.ignite(gridName);
	        return new IgniteDatabase(databaseName, this, mvStore, this.getCursorRegistry());        
    	}
    	catch(Exception e) {    		
    		throw new MongoServerException(String.format("Database %s not install!",databaseName),e);
    	}
    }
    
    @Override
    protected Set<String> listDatabaseNames() {
        Set<String> instances = Ignition.allGrids().stream().map(Ignite::name).map(n -> n==null?"default":n).collect(Collectors.toSet());
        instances.addAll(super.listDatabaseNames());
        return instances;
    }
    
    //@Override
    protected Document _getServerDescription(){
        IgniteExceptionRegistry registry;
    	List<String> hostSet = new ArrayList<>();
    	StringBuilder primary = new StringBuilder("");
    	for(ClusterNode node: admin.getIgniteClient().cluster().nodes()) {
    		hostSet.addAll(node.addresses());
    		if(node.isLocal()) {
    			node.addresses().forEach(a->{ if(primary.isEmpty()) primary.append(a);});
    		}
    	}
    	Document response = super.getServerDescription();
        var firstNode = admin.getIgniteClient().cluster().node();
    	ObjectId processId = new ObjectId(firstNode.id().toString().replaceAll("-", "").substring(0,24));
    	response.append("topologyVersion", processId);
    	response.append("hosts", hostSet);
    	response.put("primary",primary);
    	return response;
    }

    @Override
    public void close() {
        log.info("closing {}", this);
        
        for (String name : super.listDatabaseNames()) {
            MongoDatabase db = this.resolveDatabase(name);
            if(db instanceof IgniteDatabase igdb)
                igdb.close();
            if(db instanceof IgniteRemoteDatabase igdb)
                igdb.close();
        }
    }

    @Override
    public String toString() {
        if (admin==null) {
            return getClass().getSimpleName() + "[inMemory]";
        } else {
            return getClass().getSimpleName() + "[" + admin.getIgniteClient().cluster() + "]";
        }
    }

	public boolean isKeepBinary() {
		return isKeepBinary;
	}

	public void setKeepBinary(boolean isKeepBinary) {
		this.isKeepBinary = isKeepBinary;
	}

	public MongoPluginConfiguration getCfg() {
		return cfg;
	}
	
}
