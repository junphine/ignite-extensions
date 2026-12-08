package com.gmongo
import com.mongodb.client.MongoDatabase
import com.mongodb.client.MongoCollection
import com.mongodb.client.MongoCursor

//TODO: Update to 0.6
class UsageTest extends IntegrationTestCase {

  void testUsage() {

    // Collections can be accessed as a db property (like the javascript API)
    assert db.myCollection instanceof MongoCollection
    // They also can be accessed with array notation
    assert db['my.collection'] instanceof MongoCollection
    db.languages.drop()
    // Insert a document
    db.languages.insertOne([name: 'Groovy'])
    // A less verbose way to do it
    db.languages.insertOne(name: 'Ruby')
    // Yet another way
    db.languages << [name: 'Python']

    // Insert a list of documents
    db.languages.insertMany([[name: 'Javascript', type: 'prototyped'], [name: 'Ioke', type: 'prototyped']])

    def statics = ['Java', 'C', 'VB']

    statics.each {
      db.languages << [name: it, type: 'static']
    }

    // Finding the first document
    def lang = db.languages.find().first()
    assert lang.name == 'Groovy'
    // Set a new property
    lang.site = 'http://groovy.codehaus.org/'
    // Save the new version
    db.languages.replaceOne(['_id': lang['_id']],lang)

    assert db.languages.find(name: 'Groovy').first().site == 'http://groovy.codehaus.org/'

    // Counting the number of documents in the collection
    def c = db.languages.find(type: 'static')

    // Another way to count
    def c2 = db.languages.count(type: 'prototyped')

    // Updating a document using the '$set' operator
    db.languages.updateOne([name: 'Python'], [$set: [paradigms: ['object-oriented', 'functional', 'imperative']]])

    def c3 = db.languages.find(name: 'Python').first().paradigms.size()

    // Using upsert
    db.languages.updateOne([name: 'Haskel'], [$set: [paradigms: ['functional']]], true)

    assert db.languages.findOne(name: 'Haskel')

    // Removing some documents
    db.languages.remove(type: 'prototyped')
    assert 0 == db.languages.count(type: 'prototyped')

    // Removing all documents
    db.languages.remove([:])
    assert 0 == db.languages.count()

    // To ensure complete consistency in a session use DB#inRequest
    // It is analogous to user DB#requestStarted and DB#requestDone
    db.inRequest {
      db.languages.insertOne(name: 'Objective-C')
      assert 1 == db.languages.count(name: 'Objective-C')
    }
  }

  void testSortingUsage() {

    db.example.drop()

    100.times {
        db.example << [time: it, random: (Integer)(Math.random() * 100)]
    }

    def at = 0, total = db.example.find().count()

    while (at < total) {
        println "At page: ${at / 10}\n"
        db.example.find().limit(10).skip(at).sort(random: 1).each {
            println "\t-- ${it}"
        }
        println "\n--------------------------"
        at += 10
    }
  }

}
