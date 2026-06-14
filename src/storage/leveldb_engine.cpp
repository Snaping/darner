#include "darner/storage/leveldb_engine.h"

#include <stdexcept>
#include <boost/system/system_error.hpp>
#include <boost/system/error_code.hpp>
#include <boost/asio/error.hpp>
#include <boost/filesystem/operations.hpp>

#include <leveldb/iterator.h>
#include <leveldb/write_batch.h>

using namespace std;
using namespace boost;

namespace darner {

// --- leveldb_write_batch ---

void leveldb_write_batch::put(const string& key, const string& value)
{
   batch_.Put(key, value);
}

void leveldb_write_batch::remove(const string& key)
{
   batch_.Delete(key);
}

void leveldb_write_batch::clear()
{
   batch_.Clear();
}

// --- leveldb_iterator ---

leveldb_iterator::leveldb_iterator(leveldb::DB* db)
: it_(db->NewIterator(leveldb::ReadOptions()))
{
}

void leveldb_iterator::seek(const string& key)
{
   it_->Seek(key);
}

void leveldb_iterator::seek_to_first()
{
   it_->SeekToFirst();
}

void leveldb_iterator::seek_to_last()
{
   it_->SeekToLast();
}

void leveldb_iterator::next()
{
   it_->Next();
}

void leveldb_iterator::prev()
{
   it_->Prev();
}

bool leveldb_iterator::valid() const
{
   return it_->Valid();
}

string leveldb_iterator::key() const
{
   return it_->key().ToString();
}

string leveldb_iterator::value() const
{
   return it_->value().ToString();
}

// --- leveldb_engine ---

leveldb_engine::leveldb_engine()
{
}

leveldb_engine::~leveldb_engine()
{
   close();
}

void leveldb_engine::open(const string& path, bool create_if_missing)
{
   leveldb::Options options;
   options.create_if_missing = create_if_missing;

   leveldb::DB* pdb;
   if (!leveldb::DB::Open(options, path, &pdb).ok())
      throw runtime_error("leveldb_engine: can't open database: " + path);
   db_.reset(pdb);
}

void leveldb_engine::close()
{
   db_.reset();
}

void leveldb_engine::destroy(const string& path)
{
   db_.reset();
   boost::filesystem::remove_all(path);
}

void leveldb_engine::put(const string& key, const string& value, bool sync)
{
   leveldb::WriteOptions write_options;
   write_options.sync = sync;
   if (!db_->Put(write_options, key, value).ok())
      throw boost::system::system_error(boost::system::errc::io_error, boost::asio::error::get_system_category());
}

bool leveldb_engine::get(const string& key, string& value)
{
   leveldb::Status s = db_->Get(leveldb::ReadOptions(), key, &value);
   if (s.IsNotFound())
      return false;
   if (!s.ok())
      throw boost::system::system_error(boost::system::errc::io_error, boost::asio::error::get_system_category());
   return true;
}

void leveldb_engine::remove(const string& key)
{
   if (!db_->Delete(leveldb::WriteOptions(), key).ok())
      throw boost::system::system_error(boost::system::errc::io_error, boost::asio::error::get_system_category());
}

unique_ptr<write_batch> leveldb_engine::new_write_batch()
{
   return make_unique<leveldb_write_batch>();
}

void leveldb_engine::apply_write_batch(write_batch& batch)
{
   leveldb_write_batch& ldb_batch = static_cast<leveldb_write_batch&>(batch);
   if (!db_->Write(leveldb::WriteOptions(), &ldb_batch.native()).ok())
      throw boost::system::system_error(boost::system::errc::io_error, boost::asio::error::get_system_category());
}

unique_ptr<storage_iterator> leveldb_engine::new_iterator()
{
   return make_unique<leveldb_iterator>(db_.get());
}

void leveldb_engine::compact_range(const string& begin_key, const string& end_key)
{
   leveldb::Slice s_begin(begin_key);
   leveldb::Slice s_end(end_key);
   db_->CompactRange(&s_begin, &s_end);
}

} // darner
