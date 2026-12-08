package com.gmongo

import com.gmongo.internal.Patcher
import com.mongodb.ConnectionString
import com.mongodb.client.MongoDatabase as DB
import com.mongodb.client.MongoCollection
import com.mongodb.client.MongoCursor
import com.mongodb.DBObject

class GMongoTest extends IntegrationTestCase {

  void testGetDbGroovy() {
    assertTrue mongo.getDB(DB_NAME) instanceof DB
    assert mongo.getDB(DB_NAME).hasProperty(Patcher.PATCH_MARK)
  }

  void testGetDb() {
    def db = mongo.getDB(DB_NAME)
    assertTrue db instanceof DB
    assert db.hasProperty(Patcher.PATCH_MARK)
  }

  void testStaticConnect() {
    def db2 = GMongo.connect("mongodb://localhost:2701/", DB_NAME)
    assert db2.hasProperty(Patcher.PATCH_MARK)
  }

  void testMongoURIConstructor() {
    def mongo = new GMongo(new ConnectionString('mongodb://127.0.0.1:2701'))
    assert mongo.getDB(DB_NAME).hasProperty(Patcher.PATCH_MARK)
  }

}
