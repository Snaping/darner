#ifndef __DARNER_STORAGE_H__
#define __DARNER_STORAGE_H__

#include <string>
#include <vector>

#include <boost/shared_ptr.hpp>
#include <boost/function.hpp>

namespace darner {

/*
 * storage is darner's pluggable key/value backend interface.  the queue talks only to this
 * interface, so swapping leveldb for rocksdb (or, later, sqlite) is just a matter of providing a
 * new implementation.  keys and values are opaque byte strings.
 *
 * key ordering is supplied by the caller via a comparator, so the backend can store darner's
 * queue/chunk keys in their native numeric order rather than lexically.
 *
 * implementations are not thread-safe; like queue, they assume a single owning thread.
 */
class storage
{
public:

   // compares two keys, returning <0, 0, or >0.  supplied by the caller (queue) so the backend
   // orders keys numerically by (type, id) instead of lexically.
   typedef boost::function<int (const std::string& a, const std::string& b)> comparator_type;

   // an ordered set of mutations applied atomically by write().  a plain value type: backends
   // translate it into their native write batch on write().
   class batch
   {
   public:

      struct op
      {
         op(bool _del, const std::string& _key, const std::string& _value)
         : del(_del), key(_key), value(_value) {}

         bool del; // true = delete key; false = put key/value
         std::string key;
         std::string value;
      };

      void put(const std::string& key, const std::string& value)
      {
         ops.push_back(op(false, key, value));
      }

      void remove(const std::string& key)
      {
         ops.push_back(op(true, key, std::string()));
      }

      std::vector<op> ops;
   };

   // a cursor over the keyspace.  mirrors the leveldb::Iterator operations queue relies on.
   class iterator
   {
   public:

      virtual ~iterator() {}

      virtual void seek(const std::string& key) = 0; // position at the first key >= key
      virtual void seek_to_last() = 0;               // position at the last key
      virtual void next() = 0;
      virtual void prev() = 0;
      virtual bool valid() const = 0;
      virtual std::string key() const = 0;
      virtual std::string value() const = 0;
   };

   virtual ~storage() {}

   // fetches the value for key.  throws boost::system::system_error on a miss or i/o error.
   virtual void get(const std::string& key, std::string& value) = 0;

   // stores key/value.  if sync, the write is flushed durably before returning.
   virtual void put(const std::string& key, const std::string& value, bool sync) = 0;

   // applies a batch of mutations atomically.
   virtual void write(const batch& b, bool sync = false) = 0;

   // returns a new cursor over the keyspace.
   virtual boost::shared_ptr<iterator> new_iterator() = 0;

   // hints the backend to reclaim space across the inclusive key range [begin, end].
   virtual void compact_range(const std::string& begin, const std::string& end) = 0;
};

/*
 * opens (creating if necessary) a storage backend at path, ordering keys with cmp.
 * backend is "leveldb" or "rocksdb".  throws std::runtime_error if the backend isn't compiled in
 * or the store can't be opened.
 */
boost::shared_ptr<storage> open_storage(const std::string& backend,
                                        const std::string& path,
                                        storage::comparator_type cmp);

} // darner

#endif // __DARNER_STORAGE_H__
