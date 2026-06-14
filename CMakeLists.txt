PROJECT(darner)

SET(DARNER_VERSION 0.3.0)

CMAKE_MINIMUM_REQUIRED(VERSION 2.8)

CMAKE_POLICY(SET CMP0005 NEW) # don't complain about escaping the double-quotes below around DARNER_VERSION

SET(CMAKE_CXX_STANDARD 14)
SET(CMAKE_CXX_STANDARD_REQUIRED ON)

ADD_DEFINITIONS(-Wall -Wno-return-type -O2 -g -DNDEBUG -DDARNER_VERSION="${DARNER_VERSION}")

INCLUDE_DIRECTORIES(include)

# storage engine sources
SET(STORAGE_SRCS
    src/storage/leveldb_engine
    src/storage/rocksdb_engine
    )

# raft and cluster sources
SET(RAFT_SRCS
    src/raft/raft_adapter
    src/raft/raft_state_machine
    src/cluster/partition_manager
    )

ADD_EXECUTABLE(darner
               src/net/handler
               src/net/request
               src/util/log
               src/queue/iqstream
               src/queue/oqstream
               src/queue/queue
               src/queue/priority_queue
               src/queue/timing_wheel
               ${STORAGE_SRCS}
               ${RAFT_SRCS}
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
               src/queue/priority_queue
               src/queue/timing_wheel
               ${STORAGE_SRCS}
               src/util/log
               tests/queue
               tests/request
               tests/main
               )

FIND_PACKAGE(Boost 1.40.0 COMPONENTS thread system program_options unit_test_framework filesystem)

# find RocksDB
FIND_LIBRARY(ROCKSDB_LIB rocksdb)
FIND_PATH(ROCKSDB_INCLUDE rocksdb/db.h)
IF(ROCKSDB_LIB AND ROCKSDB_INCLUDE)
   INCLUDE_DIRECTORIES(${ROCKSDB_INCLUDE})
   MESSAGE(STATUS "Found RocksDB: ${ROCKSDB_LIB}")
ELSE()
   MESSAGE(WARNING "RocksDB not found. RocksDB backend will not be available.")
   SET(ROCKSDB_LIB "")
ENDIF()

# LevelDB
FIND_LIBRARY(LEVELDB_LIB leveldb)
FIND_PATH(LEVELDB_INCLUDE leveldb/db.h)
IF(LEVELDB_LIB AND LEVELDB_INCLUDE)
   INCLUDE_DIRECTORIES(${LEVELDB_INCLUDE})
   MESSAGE(STATUS "Found LevelDB: ${LEVELDB_LIB}")
ENDIF()

# find NuRaft
FIND_LIBRARY(NURAFT_LIB nuraft)
FIND_PATH(NURAFT_INCLUDE libnuraft/nuraft.hxx)
IF(NURAFT_LIB AND NURAFT_INCLUDE)
   INCLUDE_DIRECTORIES(${NURAFT_INCLUDE})
   MESSAGE(STATUS "Found NuRaft: ${NURAFT_LIB}")
ELSE()
   MESSAGE(WARNING "NuRaft not found. Raft cluster features will not be available.")
   SET(NURAFT_LIB "")
ENDIF()

TARGET_LINK_LIBRARIES(darner pthread ${Boost_LIBRARIES} ${LEVELDB_LIB} snappy ${ROCKSDB_LIB} ${NURAFT_LIB})
TARGET_LINK_LIBRARIES(db ${Boost_LIBRARIES})
TARGET_LINK_LIBRARIES(test pthread ${Boost_LIBRARIES} ${LEVELDB_LIB} snappy ${ROCKSDB_LIB})

INSTALL(TARGETS darner DESTINATION bin)
