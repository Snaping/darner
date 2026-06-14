#include "darner/storage/storage.h"

#include <stdexcept>

namespace darner {

// backend factory functions, defined in their respective translation units.  the rocksdb backend
// is only compiled (and linked) when DARNER_HAVE_ROCKSDB is defined.
boost::shared_ptr<storage> make_leveldb_storage(const std::string& path, storage::comparator_type cmp);
#ifdef DARNER_HAVE_ROCKSDB
boost::shared_ptr<storage> make_rocksdb_storage(const std::string& path, storage::comparator_type cmp);
#endif

boost::shared_ptr<storage> open_storage(const std::string& backend,
                                        const std::string& path,
                                        storage::comparator_type cmp)
{
   if (backend == "leveldb")
      return make_leveldb_storage(path, cmp);
#ifdef DARNER_HAVE_ROCKSDB
   if (backend == "rocksdb")
      return make_rocksdb_storage(path, cmp);
#endif
   throw std::runtime_error("unknown or unavailable storage backend: '" + backend + "'");
}

} // darner
