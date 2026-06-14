#include "darner/storage/rocksdb_engine.h"

#include <stdexcept>

#include <boost/system/system_error.hpp>
#include <boost/system/error_code.hpp>
#include <boost/asio/error.hpp>
#include <boost/filesystem/operations.hpp>

#include <rocksdb/iterator.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>

using namespace std;
using namespace boost;

namespace darner {

// --- rocksdb_write_batch ---

void rocksdb_write_batch::put(const string& key, const string& value)
{
   batch_.Put(key, value);
}

void rocksdb_write_batch::remove(const string& key)
{
   batch_.Delete(key);
}

void rocksdb_write_batch::clear()
{
   batch_.Clear();
}

// --- rocksdb_iterator ---

rocksdb_iterator::rocksdb_iterator(rocksdb::DB* db)
: it_(db->NewIterator(rocksdb::ReadOptions()))
{
}

void rocksdb_iterator::seek(const string& key)
{
   it_->Seek(key);
}

void rocksdb_iterator::seek_to_first()
{
   it_->SeekToFirst();
}

void rocksdb_iterator::seek_to_last()
{
   it_->SeekToLast();
}

void rocksdb_iterator::next()
{
   it_->Next();
}

void rocksdb_iterator::prev()
{
   it_->Prev();
}

bool rocksdb_iterator::valid() const
{
   return it_->Valid();
}

string rocksdb_iterator::key() const
{
   return it_->key().ToString();
}

string rocksdb_iterator::value() const
{
   return it_->value().ToString();
}

// --- rocksdb_engine ---

rocksdb_engine::rocksdb_engine()
: db_(nullptr)
{
}

rocksdb_engine::~rocksdb_engine()
{
   close();
}

void rocksdb_engine::open(const string& path, bool create_if_missing)
{
   rocksdb::Options options;
   options.create_if_missing = create_if_missing;

   // rocksdb-specific tuning
   options.IncreaseParallelism();
   options.OptimizeLevelStyleCompaction();

   rocksdb::Status s = rocksdb::DB::Open(options, path, &db_);
   if (!s.ok())
      throw runtime_error("rocksdb_engine: can't open database: " + path + " (" + s.ToString() + ")");
}

void rocksdb_engine::close()
{
   delete db_;
   db_ = nullptr;
}

void rocksdb_engine::destroy(const string& path)
{
   close();
   rocksdb::DestroyDB(path, rocksdb::Options());
   boost::filesystem::remove_all(path);
}

void rocksdb_engine::put(const string& key, const string& value, bool sync)
{
   rocksdb::WriteOptions write_options;
   write_options.sync = sync;
   if (!db_->Put(write_options, key, value).ok())
      throw system::system_error(system::errc::io_error, asio::error::get_system_category());
}

bool rocksdb_engine::get(const string& key, string& value)
{
   rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), key, &value);
   if (s.IsNotFound())
      return false;
   if (!s.ok())
      throw system::system_error(system::errc::io_error, asio::error::get_system_category());
   return true;
}

void rocksdb_engine::remove(const string& key)
{
   if (!db_->Delete(rocksdb::WriteOptions(), key).ok())
      throw system::system_error(system::errc::io_error, asio::error::get_system_category());
}

unique_ptr<write_batch> rocksdb_engine::new_write_batch()
{
   return make_unique<rocksdb_write_batch>();
}

void rocksdb_engine::apply_write_batch(write_batch& batch)
{
   rocksdb_write_batch& rdb_batch = static_cast<rocksdb_write_batch&>(batch);
   if (!db_->Write(rocksdb::WriteOptions(), &rdb_batch.native()).ok())
      throw system::system_error(system::errc::io_error, asio::error::get_system_category());
}

unique_ptr<storage_iterator> rocksdb_engine::new_iterator()
{
   return make_unique<rocksdb_iterator>(db_);
}

void rocksdb_engine::compact_range(const string& begin_key, const string& end_key)
{
   rocksdb::Slice s_begin(begin_key);
   rocksdb::Slice s_end(end_key);
   db_->CompactRange(rocksdb::CompactRangeOptions(), &s_begin, &s_end);
}

} // darner
