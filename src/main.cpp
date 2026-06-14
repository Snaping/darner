#include <iostream>
#include <fstream>

#include <pthread.h>
#include <signal.h>
#include <boost/thread.hpp>
#include <boost/program_options.hpp>
#include <boost/filesystem/operations.hpp>

#include "darner/util/log.h"
#include "darner/net/server.hpp"
#include "darner/cluster/cluster_config.h"

using namespace std;
using namespace boost;
namespace po = boost::program_options;
namespace fs = boost::filesystem;
using namespace darner;

int main(int argc, char * argv[])
{
   po::options_description generic("Generic options");

   string config_path;
   // options only available via command-line
   generic.add_options()
      ("version,v", "prints the version and exits")
      ("help,h", "produce help message")
      ("config,c", po::value<string>(&config_path), "config file path");

   // options allow both on command line and in a config file
   int port;
   string data_path;
   string storage_type;
   int node_id;
   string cluster_nodes;
   int num_partitions;
   string raft_data_path;

   po::options_description config("Configuration");
   config.add_options()
      ("debug", "debug (verbose) output")
      ("port,p", po::value<int>(&port)->default_value(22133), "port upon which to listen")
      ("data,d", po::value<string>(&data_path)->default_value("data"), "data directory")
      ("storage,s", po::value<string>(&storage_type)->default_value("rocksdb"), "storage engine (rocksdb or leveldb)")
      ("node-id", po::value<int>(&node_id)->default_value(0), "this node's ID in the cluster (0-based)")
      ("cluster-nodes", po::value<string>(&cluster_nodes)->default_value(""), "comma-separated cluster node endpoints (host1:port1,host2:port2,...)")
      ("partitions", po::value<int>(&num_partitions)->default_value(16), "number of topic partitions")
      ("raft-data", po::value<string>(&raft_data_path)->default_value(""), "path for Raft log storage (default: data_path/raft)")
  ;

   po::options_description cmdline_options;
   cmdline_options.add(generic).add(config);

   po::options_description config_file_options;
   config_file_options.add(config);

   po::variables_map vm;
   po::store(po::command_line_parser(argc, argv).options(cmdline_options).run(), vm);
   try
   {
      notify(vm);
   }
   catch (const po::error & e)
   {
      cout << "error parsing commandline options: " << e.what() << endl;
      return 1;
   }

   if (vm.count("help"))
   {
      cout << cmdline_options << endl;
      return 0;
   }

   if (vm.count("version"))
   {
      cout << DARNER_VERSION << endl;
      return 0;
   }

   if (vm.count("config"))
   {
      ifstream in(config_path.c_str());
      if (!in)
      {
         cerr << "can't open config file: " << config_path << endl;
         return 1;
      }
      else
      {
         po::store(po::parse_config_file(in, config_file_options), vm);
         try
         {
            notify(vm);
         }
         catch (const po::error & e)
         {
            cerr << "error reading config file: " << e.what() << endl;
            return 1;
         }
      }
   }

   if (!fs::exists(data_path) || !fs::is_directory(data_path))
   {
      cerr << "cannot find the data directory: " << data_path << endl;
      return 1;
   }

   log::init(vm.count("debug"));

   log::INFO("darner: queue server");
   log::INFO("build: %1% (%2%) v%3% (c) Wavii, Inc.", __DATE__, __TIME__, DARNER_VERSION);
   log::INFO("listening on port: %1%", port);
   log::INFO("data dir: %1%", data_path);
   log::INFO("storage engine: %1%", storage_type);

   // set up cluster config
   darner::cluster_config ccfg;
   ccfg.node_id = node_id;
   ccfg.num_partitions = num_partitions;
   if (raft_data_path.empty())
      ccfg.raft_data_path = data_path + "/raft";
   else
      ccfg.raft_data_path = raft_data_path;

   bool cluster_mode = !cluster_nodes.empty();
   if (cluster_mode)
   {
      ccfg.parse_cluster_nodes(cluster_nodes);
      ccfg.node_endpoint = cluster_nodes.empty() ? "localhost" : ccfg.cluster_nodes[node_id].second;
      log::INFO("cluster mode: node %1% of %2% nodes, %3% partitions",
                node_id, (int)ccfg.cluster_nodes.size(), num_partitions);
   }
   else
   {
      log::INFO("standalone mode (no cluster)");
   }

   if (vm.count("debug"))
      log::INFO("debug logging is turned ON");

   // TODO: we're doing some manual pthread/signal stuff here
   // migrate to signal_set when we are ready to use boost 1.47 

   sigset_t new_mask;
   sigfillset(&new_mask);
   sigset_t old_mask;
   pthread_sigmask(SIG_BLOCK, &new_mask, &old_mask);

   log::INFO("starting up");

   server srv(data_path, port, storage_type, cluster_mode ? &ccfg : NULL);

   // Restore previous signals.
   pthread_sigmask(SIG_SETMASK, &old_mask, 0);

   // Wait for signal indicating time to shut down.
   sigset_t wait_mask;
   sigemptyset(&wait_mask);
   sigaddset(&wait_mask, SIGINT);
   sigaddset(&wait_mask, SIGQUIT);
   sigaddset(&wait_mask, SIGTERM);
   pthread_sigmask(SIG_BLOCK, &wait_mask, 0);
   int sig = 0;
   sigwait(&wait_mask, &sig);

   // Stop the server.
   log::INFO("received signal. stopping server and finishing work.");

   srv.stop(); // stop accepting, wait for connections to all close out

   log::INFO("shut down. ciao.");

   return 0;
}
