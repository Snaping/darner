#include "darner/storage/storage.h"

#include <stdexcept>

#include <boost/scoped_ptr.hpp>
#include <boost/system/system_error.hpp>

#include <leveldb/db.h>
#include <leveldb/comparator.h>
#include <leveldb/write_batch.h>
#include <leveldb/iterator.h>

using namespace std;
using namespace darner;

namespace {

inline void throw_io()
{
   throw boost::system::system_error(boost::system::errc::make_error_code(boost::system::errc::io_error));
}

// adapts darner's comparator_type to a leveldb::Comparator.  the Name() is kept as
// "queue::comparator" (the name the pre-refactor darner used) so existing journals still open.
class leveldb_comparator : public leveldb::Comparator
{
public:

   leveldb_comparator(storage::comparator_type cmp) : cmp_(cmp) {}

   int Compare(const leveldb::Slice& a, const leveldb::Slice& b) const
   {
      return cmp_(string(a.data(), a.size()), string(b.data(), b.size()));
   }

   const char* Name() const { return "queue::comparator"; }
   void FindShortestSeparator(string*, const leveldb::Slice&) const {}
   void FindShortSuccessor(string*) const {}

private:

   storage::comparator_type cmp_;
};

class leveldb_iterator : public storage::iterator
{
public:

   explicit leveldb_iterator(leveldb::Iterator* it) : it_(it) {}

   void seek(const string& key)  { it_->Seek(leveldb::Slice(key)); }
   void seek_to_last()           { it_->SeekToLast(); }
   void next()                   { it_->Next(); }
   void prev()                   { it_->Prev(); }
   bool valid() const            { return it_->Valid(); }
   string key() const            { return it_->key().ToString(); }
   string value() const          { return it_->value().ToString(); }

private:

   boost::scoped_ptr<leveldb::Iterator> it_;
};

class leveldb_storage : public storage
{
public:

   leveldb_storage(const string& path, storage::comparator_type cmp)
   : cmp_(cmp)
   {
      leveldb::Options options;
      options.create_if_missing = true;
      options.comparator = &cmp_;
      leveldb::DB* pdb;
      leveldb::Status s = leveldb::DB::Open(options, path, &pdb);
      if (!s.ok())
         throw runtime_error("can't open journal: " + path + ": " + s.ToString());
      db_.reset(pdb);
   }

   void get(const string& key, string& value)
   {
      if (!db_->Get(leveldb::ReadOptions(), leveldb::Slice(key), &value).ok())
         throw_io();
   }

   void put(const string& key, const string& value, bool sync)
   {
      leveldb::WriteOptions options;
      options.sync = sync;
      if (!db_->Put(options, leveldb::Slice(key), leveldb::Slice(value)).ok())
         throw_io();
   }

   void write(const storage::batch& b, bool sync)
   {
      leveldb::WriteBatch wb;
      for (vector<storage::batch::op>::const_iterator it = b.ops.begin(); it != b.ops.end(); ++it)
      {
         if (it->del)
            wb.Delete(leveldb::Slice(it->key));
         else
            wb.Put(leveldb::Slice(it->key), leveldb::Slice(it->value));
      }
      leveldb::WriteOptions options;
      options.sync = sync;
      if (!db_->Write(options, &wb).ok())
         throw_io();
   }

   boost::shared_ptr<storage::iterator> new_iterator()
   {
      return boost::shared_ptr<storage::iterator>(
         new leveldb_iterator(db_->NewIterator(leveldb::ReadOptions())));
   }

   void compact_range(const string& begin, const string& end)
   {
      leveldb::Slice b(begin), e(end);
      db_->CompactRange(&b, &e);
   }

private:

   // cmp_ is declared before db_ so that db_ (which references it) is destroyed first
   leveldb_comparator cmp_;
   boost::scoped_ptr<leveldb::DB> db_;
};

} // anonymous

namespace darner {

boost::shared_ptr<storage> make_leveldb_storage(const string& path, storage::comparator_type cmp)
{
   return boost::shared_ptr<storage>(new leveldb_storage(path, cmp));
}

} // darner
