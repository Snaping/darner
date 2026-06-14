PROJECT(darner)

SET(DARNER_VERSION 0.2.0)

CMAKE_MINIMUM_REQUIRED(VERSION 2.4)

CMAKE_POLICY(SET CMP0005 NEW) # don't complain about escaping the double-quotes below around DARNER_VERSION

ADD_DEFINITIONS(-Wall -Wno-return-type -O2 -g -DNDEBUG -DDARNER_VERSION="${DARNER_VERSION}")

INCLUDE_DIRECTORIES(include)

# rocksdb storage backend is optional; enable with -DUSE_ROCKSDB=ON.  when on, the storage factory
# (src/storage/storage.cpp) compiles its rocksdb branch via DARNER_HAVE_ROCKSDB and we build + link
# the rocksdb adapter.  when off, nothing in darner includes rocksdb headers or links rocksdb.
OPTION(USE_ROCKSDB "build the rocksdb storage backend" OFF)

IF(USE_ROCKSDB)
   ADD_DEFINITIONS(-DDARNER_HAVE_ROCKSDB)
   SET(ROCKSDB_STORAGE src/storage/rocksdb_storage)
   SET(ROCKSDB_LIB rocksdb)
ENDIF()

ADD_EXECUTABLE(darner
               src/net/handler
               src/net/request
               src/util/log
               src/queue/iqstream
               src/queue/oqstream
               src/queue/queue
               src/storage/storage
               src/storage/leveldb_storage
               ${ROCKSDB_STORAGE}
               src/main
               )

ADD_EXECUTABLE(db
               bench/db
               )

ADD_EXECUTABLE(test
               src/net/request
               src/queue/iqstream
               src/queue/oqstream
               src/queue/queue
               src/storage/storage
               src/storage/leveldb_storage
               ${ROCKSDB_STORAGE}
               src/util/log
               tests/queue
               tests/request
               tests/main
               )

FIND_PACKAGE(Boost 1.40.0 COMPONENTS thread system program_options unit_test_framework filesystem)

TARGET_LINK_LIBRARIES(darner pthread ${Boost_LIBRARIES} leveldb snappy ${ROCKSDB_LIB})
TARGET_LINK_LIBRARIES(db ${Boost_LIBRARIES})
TARGET_LINK_LIBRARIES(test pthread ${Boost_LIBRARIES} leveldb snappy ${ROCKSDB_LIB})

INSTALL(TARGETS darner DESTINATION bin)
