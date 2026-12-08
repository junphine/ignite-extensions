package com.gmongo


import com.mongodb.WriteConcern
import groovy.test.GroovyTestCase

class IntegrationTestCase extends GroovyTestCase {

  static DB_NAME = 'graph'

  def mongo, db

  void setUp() {
    mongo = new GMongo('mongodb://localhost:2701/'+DB_NAME)
    db = mongo.getDB(DB_NAME)
  }

  void testNothing() {}
}
