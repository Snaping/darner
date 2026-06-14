#ifndef __DARNER_LEVELDB_ENGINE_H__
#define __DARNER_LEVELDB_ENGINE_H__

#include <boost/scoped_ptr.hpp>

#include <leveldb/db.h>

#include "darner/storage/storage_engine.h"

namespace darner {

class leveldb_write_batch : public write_batch
{
public:
   leveldb_write_batch() {}
   ~leveldb_write_batch() {}

   void put(const std::string& key, const std::string& value) override;
   void remove(const std::string& key) override;
   void clear() override;

   leveldb::WriteBatch& native() { return batch_; }

private:
   leveldb::WriteBatch batch_;
};

class leveldb_iterator : public storage_iterator
{
public:
   leveldb_iterator(leveldb::DB* db);
   ~leveldb_iterator() {}

   void seek(const std::string& key) override;
   void seek_to_first() override;
   void seek_to_last() override;
   void next() override;
   void prev() override;
   bool valid() const override;
   std::string key() const override;
   std::string value() const override;

private:
   boost::scoped_ptr<leveldb::Iterator> it_;
};

class leveldb_engine : public storage_engine
{
public:
   leveldb_engine();
   ~leveldb_engine();

   void open(const std::string& path, bool create_if_missing = true) override;
   void close() override;
   void destroy(const std::string& path) override;

   void put(const std::string& key, const std::string& value, bool sync = false) override;
   bool get(const std::string& key, std::string& value) override;
   void remove(const std::string& key) override;

   std::unique_ptr<write_batch> new_write_batch() override;
   void apply_write_batch(write_batch& batch) override;

   std::unique_ptr<storage_iterator> new_iterator() override;

   void compact_range(const std::string& begin_key, const std::string& end_key) override;

   std::string name() const override { return "leveldb"; }

private:
   boost::scoped_ptr<leveldb::DB> db_;
};

} // darner

#endif // __DARNER_LEVELDB_ENGINE_H__
