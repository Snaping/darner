#include "darner/storage/storage.h"

#include <stdexcept>

#include <boost/scoped_ptr.hpp>
#include <boost/system/system_error.hpp>

#include <rocksdb/db.h>
#include <rocksdb/comparator.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/iterator.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>

using namespace std;
using namespace darner;

namespace {

inline void throw_io()
{
   throw boost::system::system_error(boost::system::errc::make_error_code(boost::system::errc::io_error));
}

// adapts darner's comparator_type to a rocksdb::Comparator.  the Name() matches the leveldb backend
// ("queue::comparator") so the two backends order keys identically.
class rocksdb_comparator : public rocksdb::Comparator
{
public:

   rocksdb_comparator(storage::comparator_type cmp) : cmp_(cmp) {}

   int Compare(const rocksdb::Slice& a, const rocksdb::Slice& b) const
   {
      return cmp_(string(a.data(), a.size()), string(b.data(), b.size()));
   }

   const char* Name() const { return "queue::comparator"; }
   void FindShortestSeparator(string*, const rocksdb::Slice&) const {}
   void FindShortSuccessor(string*) const {}

private:

   storage::comparator_type cmp_;
};

class rocksdb_iterator : public storage::iterator
{
public:

   explicit rocksdb_iterator(rocksdb::Iterator* it) : it_(it) {}

   void seek(const string& key)  { it_->Seek(rocksdb::Slice(key)); }
   void seek_to_last()           { it_->SeekToLast(); }
   void next()                   { it_->Next(); }
   void prev()                   { it_->Prev(); }
   bool valid() const            { return it_->Valid(); }
   string key() const            { return it_->key().ToString(); }
   string value() const          { return it_->value().ToString(); }

private:

   boost::scoped_ptr<rocksdb::Iterator> it_;
};

class rocksdb_storage : public storage
{
public:

   rocksdb_storage(const string& path, storage::comparator_type cmp)
   : cmp_(cmp)
   {
      rocksdb::Options options;
      options.create_if_missing = true;
      options.comparator = &cmp_;
      rocksdb::DB* pdb;
      rocksdb::Status s = rocksdb::DB::Open(options, path, &pdb);
      if (!s.ok())
         throw runtime_error("can't open journal: " + path + ": " + s.ToString());
      db_.reset(pdb);
   }

   void get(const string& key, string& value)
   {
      if (!db_->Get(rocksdb::ReadOptions(), rocksdb::Slice(key), &value).ok())
         throw_io();
   }

   void put(const string& key, const string& value, bool sync)
   {
      rocksdb::WriteOptions options;
      options.sync = sync;
      if (!db_->Put(options, rocksdb::Slice(key), rocksdb::Slice(value)).ok())
         throw_io();
   }

   void write(const storage::batch& b, bool sync)
   {
      rocksdb::WriteBatch wb;
      for (vector<storage::batch::op>::const_iterator it = b.ops.begin(); it != b.ops.end(); ++it)
      {
         if (it->del)
            wb.Delete(rocksdb::Slice(it->key));
         else
            wb.Put(rocksdb::Slice(it->key), rocksdb::Slice(it->value));
      }
      rocksdb::WriteOptions options;
      options.sync = sync;
      if (!db_->Write(options, &wb).ok())
         throw_io();
   }

   boost::shared_ptr<storage::iterator> new_iterator()
   {
      return boost::shared_ptr<storage::iterator>(
         new rocksdb_iterator(db_->NewIterator(rocksdb::ReadOptions())));
   }

   void compact_range(const string& begin, const string& end)
   {
      rocksdb::Slice b(begin), e(end);
      db_->CompactRange(rocksdb::CompactRangeOptions(), &b, &e);
   }

private:

   // cmp_ is declared before db_ so that db_ (which references it) is destroyed first
   rocksdb_comparator cmp_;
   boost::scoped_ptr<rocksdb::DB> db_;
};

} // anonymous

namespace darner {

boost::shared_ptr<storage> make_rocksdb_storage(const string& path, storage::comparator_type cmp)
{
   return boost::shared_ptr<storage>(new rocksdb_storage(path, cmp));
}

} // darner
