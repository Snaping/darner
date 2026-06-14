#ifndef __DARNER_STORAGE_FACTORY_H__
#define __DARNER_STORAGE_FACTORY_H__

#include <memory>
#include <string>
#include <stdexcept>

#include "darner/storage/storage_engine.h"
#include "darner/storage/leveldb_engine.h"
#include "darner/storage/rocksdb_engine.h"

namespace darner {

class storage_factory
{
public:
   // create a storage engine by name ("leveldb" or "rocksdb")
   static std::unique_ptr<storage_engine> create(const std::string& engine_name)
   {
      if (engine_name == "leveldb")
         return std::unique_ptr<storage_engine>(new leveldb_engine());
      else if (engine_name == "rocksdb")
         return std::unique_ptr<storage_engine>(new rocksdb_engine());
      else
         throw std::runtime_error("unknown storage engine: " + engine_name);
   }
};

} // darner

#endif // __DARNER_STORAGE_FACTORY_H__
