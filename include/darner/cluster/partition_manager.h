#ifndef __DARNER_PARTITION_MANAGER_H__
#define __DARNER_PARTITION_MANAGER_H__

#include <string>
#include <functional>

#include <boost/cstdint.hpp>
#include <boost/functional/hash.hpp>

namespace darner {

/*
 * manages topic-to-partition mapping for a darner cluster.
 *
 * each queue name is hashed to a partition number.
 * partitions are distributed across cluster nodes.
 * only the Raft leader for a partition handles writes to that partition's queues.
 *
 * routing:
 *   client → any node: GET/SET queue1
 *   node computes partition = hash("queue1") % num_partitions
 *   if this node is leader for that partition → handle directly
 *   else → redirect to the leader (return REDIRECT response with leader address)
 */
class partition_manager
{
public:
   typedef std::function<std::string(int partition_id)> leader_resolver;

   partition_manager(int num_partitions, int node_id,
                     const leader_resolver& resolver);

   ~partition_manager() {}

   // compute which partition a queue belongs to
   int get_partition(const std::string& queue_name) const;

   // check if this node is the leader for the given queue
   bool is_local_leader(const std::string& queue_name) const;

   // get the leader endpoint for a queue's partition
   // returns empty string if this node is the leader
   std::string get_leader_endpoint(const std::string& queue_name) const;

   // get the number of partitions
   int num_partitions() const { return num_partitions_; }

private:
   int num_partitions_;
   int node_id_;
   leader_resolver resolver_;

   // simple hash-based partition assignment:
   // partition P is led by node (P % num_nodes)
   // for now, assumes this node handles its assigned partitions
   // in a real implementation, this would query Raft for actual leader
};

} // darner

#endif // __DARNER_PARTITION_MANAGER_H__
