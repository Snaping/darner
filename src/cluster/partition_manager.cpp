#include "darner/cluster/partition_manager.h"

using namespace std;

namespace darner {

partition_manager::partition_manager(int num_partitions, int node_id,
                                     const leader_resolver& resolver)
: num_partitions_(num_partitions),
  node_id_(node_id),
  resolver_(resolver)
{
}

int partition_manager::get_partition(const string& queue_name) const
{
   boost::hash<string> hasher;
   size_t h = hasher(queue_name);
   return static_cast<int>(h % num_partitions_);
}

bool partition_manager::is_local_leader(const string& queue_name) const
{
   // in a full implementation, this would check Raft leader status
   // for now, assume this node is leader for all its assigned partitions
   // (single-node mode or when Raft hasn't been initialized)
   string leader = resolver_(get_partition(queue_name));
   return leader.empty() || leader == "self";
}

string partition_manager::get_leader_endpoint(const string& queue_name) const
{
   if (is_local_leader(queue_name))
      return ""; // this node is the leader

   return resolver_(get_partition(queue_name));
}

} // darner
