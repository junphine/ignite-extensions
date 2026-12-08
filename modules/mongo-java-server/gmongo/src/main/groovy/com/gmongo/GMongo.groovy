/*
Copyright 2010-2014 Paulo Poiati

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package com.gmongo

import com.mongodb.MongoClientSettings

import java.util.List;

import com.mongodb.client.MongoClient
import com.mongodb.client.MongoClients
import com.mongodb.ConnectionString
import com.mongodb.client.MongoDatabase as DB
import com.mongodb.client.MongoCollection
import com.mongodb.client.MongoCursor

import com.gmongo.internal.DBPatcher

class GMongo {

    @Delegate
    MongoClient mongo

    static DB connect(String addr, String db) {
        patchAndReturn MongoClients.create(addr).getDatabase(db)
    }

    GMongo(MongoClient mongo) {
        this.mongo = mongo
    }

    GMongo() {
        this.mongo = MongoClients.create()
    }


    GMongo(String addr) {
        this.mongo = MongoClients.create(addr)
    }

    GMongo(ConnectionString addr) {
        this.mongo = MongoClients.create(addr)
    }

    GMongo(MongoClientSettings opts) {
        this.mongo = MongoClients.create(opts)
    }

    DB getDB(String name) {
        patchAndReturn mongo.getDatabase(name)
    }

    static private patchAndReturn(db) {
        DBPatcher.patch(db); return db
    }
}
