#ifndef __DARNER_ROCKSDB_ENGINE_H__
#define __DARNER_ROCKSDB_ENGINE_H__

#include <memory>

#include <rocksdb/db.h>

#include "darner/storage/storage_engine.h"

namespace darner {

class rocksdb_write_batch : public write_batch
{
public:
   rocksdb_write_batch() {}
   ~rocksdb_write_batch() {}

   void put(const std::string& key, const std::string& value) override;
   void remove(const std::string& key) override;
   void clear() override;

   rocksdb::WriteBatch& native() { return batch_; }

private:
   rocksdb::WriteBatch batch_;
};

class rocksdb_iterator : public storage_iterator
{
public:
   rocksdb_iterator(rocksdb::DB* db);
   ~rocksdb_iterator() {}

   void seek(const std::string& key) override;
   void seek_to_first() override;
   void seek_to_last() override;
   void next() override;
   void prev() override;
   bool valid() const override;
   std::string key() const override;
   std::string value() const override;

private:
   std::unique_ptr<rocksdb::Iterator> it_;
};

class rocksdb_engine : public storage_engine
{
public:
   rocksdb_engine();
   ~rocksdb_engine();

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

   std::string name() const override { return "rocksdb"; }

private:
   rocksdb::DB* db_;
};

} // darner

#endif // __DARNER_ROCKSDB_ENGINE_H__
