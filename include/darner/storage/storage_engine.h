#ifndef __DARNER_STORAGE_ENGINE_H__
#define __DARNER_STORAGE_ENGINE_H__

#include <memory>
#include <string>

namespace darner {

/*
 * abstract write batch for atomic multi-key operations.
 * each backend wraps its native batch type (leveldb::WriteBatch, rocksdb::WriteBatch, etc.)
 */
class write_batch
{
public:
   virtual ~write_batch() {}

   virtual void put(const std::string& key, const std::string& value) = 0;
   virtual void remove(const std::string& key) = 0;
   virtual void clear() = 0;
};

/*
 * abstract forward/backward iterator over key-value pairs.
 * mirrors the essential semantics of leveldb/rocksdb iterators.
 */
class storage_iterator
{
public:
   virtual ~storage_iterator() {}

   virtual void seek(const std::string& key) = 0;
   virtual void seek_to_first() = 0;
   virtual void seek_to_last() = 0;
   virtual void next() = 0;
   virtual void prev() = 0;
   virtual bool valid() const = 0;
   virtual std::string key() const = 0;
   virtual std::string value() const = 0;
};

/*
 * abstract storage engine interface.
 *
 * all keys are compared using default byte-wise (lexicographic) ordering.
 * callers must encode keys so that this ordering produces the desired sort
 * (e.g. big-endian integer encoding for numeric ids).
 *
 * the engine is not thread-safe; the caller (darner) is expected to be
 * single-threaded on its io_service event loop.
 */
class storage_engine
{
public:
   virtual ~storage_engine() {}

   // --- lifecycle ---

   // open or create the database at the given path
   virtual void open(const std::string& path, bool create_if_missing = true) = 0;

   // close the database (release file handles)
   virtual void close() = 0;

   // destroy the database at the given path (remove all files)
   virtual void destroy(const std::string& path) = 0;

   // --- basic read/write ---

   // write a key-value pair. if sync is true, the write is fsynced before returning.
   virtual void put(const std::string& key, const std::string& value, bool sync = false) = 0;

   // read a value by key. returns true if found, false otherwise.
   virtual bool get(const std::string& key, std::string& value) = 0;

   // delete a key. no error if the key doesn't exist.
   virtual void remove(const std::string& key) = 0;

   // --- batch operations ---

   // create a new write batch
   virtual std::unique_ptr<write_batch> new_write_batch() = 0;

   // atomically apply a write batch
   virtual void apply_write_batch(write_batch& batch) = 0;

   // --- iteration ---

   // create a new iterator positioned before the first key
   virtual std::unique_ptr<storage_iterator> new_iterator() = 0;

   // --- maintenance ---

   // hint the engine to compact the key range [begin, end].
   // begin and end are inclusive. engines that don't support this may no-op.
   virtual void compact_range(const std::string& begin_key, const std::string& end_key) = 0;

   // --- info ---

   // return the engine name (e.g. "leveldb", "rocksdb")
   virtual std::string name() const = 0;
};

} // darner

#endif // __DARNER_STORAGE_ENGINE_H__
