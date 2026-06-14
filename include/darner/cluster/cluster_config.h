#ifndef __DARNER_CLUSTER_CONFIG_H__
#define __DARNER_CLUSTER_CONFIG_H__

#include <string>
#include <vector>
#include <utility>

namespace darner {

/*
 * configuration for a darner cluster.
 * specifies the node's identity, peer nodes, and partitioning scheme.
 */
struct cluster_config
{
   int node_id;                       // this node's ID (0-based)
   std::string node_endpoint;         // this node's address (host:port)
   std::vector<std::pair<int, std::string>> cluster_nodes; // all nodes: (id, endpoint)
   int num_partitions;                // number of topic partitions (default 16)
   std::string raft_data_path;        // path for Raft log storage

   cluster_config()
   : node_id(0),
     num_partitions(16)
   {}

   // parse cluster nodes from comma-separated string: "host1:port1,host2:port2,..."
   void parse_cluster_nodes(const std::string& nodes_str)
   {
      cluster_nodes.clear();
      std::string::size_type start = 0;
      int id = 0;
      while (start < nodes_str.size())
      {
         std::string::size_type end = nodes_str.find(',', start);
         if (end == std::string::npos)
            end = nodes_str.size();
         std::string endpoint = nodes_str.substr(start, end - start);
         cluster_nodes.push_back(std::make_pair(id, endpoint));
         start = end + 1;
         ++id;
      }
   }
};

} // darner

#endif // __DARNER_CLUSTER_CONFIG_H__
