#ifndef __DARNER_RAFT_ADAPTER_H__
#define __DARNER_RAFT_ADAPTER_H__

#include <memory>
#include <string>
#include <vector>
#include <mutex>
#include <map>

#include <boost/asio.hpp>
#include <boost/cstdint.hpp>

#include "darner/storage/storage_engine.h"

// NuRaft headers
#include <libnuraft/nuraft.hxx>

namespace darner {

/*
 * adapts NuRaft's interfaces to work with darner's boost::asio event loop
 * and StorageEngine abstraction.
 *
 * implements:
 * - nuraft::state_mgr: manages cluster configuration and server state
 * - nuraft::log_store: persists Raft log entries to StorageEngine
 * - nuraft::rpc_listener: accepts Raft RPC connections via boost::asio
 * - nuraft::rpc_client: sends Raft RPC requests via boost::asio
 *
 * thread safety: NuRaft runs on its own threads. callbacks into darner's
 * queue operations must be marshalled to the main io_service thread via
 * boost::asio::post() or strand.
 */

// --- raft log entry (serialized to storage) ---
struct raft_log_entry
{
   enum command_type : boost::uint8_t
   {
      CMD_ENQUEUE = 1,
      CMD_DEQUEUE = 2,
      CMD_FLUSH   = 3,
      CMD_DELETE  = 4
   };

   command_type cmd;
   std::string queue_name;
   std::string data;       // message data for ENQUEUE
   unsigned int priority;  // for ENQUEUE
   boost::uint32_t delay_ms; // for ENQUEUE
   boost::uint64_t id;     // for DEQUEUE

   // serialize/deserialize
   std::string serialize() const;
   static raft_log_entry deserialize(const std::string& data);
};

// --- state manager ---
class raft_state_mgr : public nuraft::state_mgr
{
public:
   raft_state_mgr(int server_id, const std::string& endpoint,
                  const std::string& raft_data_path);

   // nuraft::state_mgr interface
   nuraft::ptr<nuraft::cluster_config> load_config() override;
   void save_config(const nuraft::cluster_config& config) override;
   void save_state(const nuraft::srv_state& state) override;
   nuraft::ptr<nuraft::srv_state> read_state() override;
   nuraft::ptr<nuraft::log_store> load_log_store() override;
   int32 server_id() override { return server_id_; }
   void system_exit(const int exit_code) override {}

   // cluster management
   void set_cluster_config(const std::vector<std::pair<int, std::string>>& nodes);
   bool is_leader() const;

private:
   int server_id_;
   std::string endpoint_;
   std::string raft_data_path_;
   nuraft::ptr<nuraft::srv_state> cur_state_;
   nuraft::ptr<nuraft::cluster_config> cur_config_;
};

// --- log store (persists Raft log to StorageEngine) ---
class raft_log_store : public nuraft::log_store
{
public:
   raft_log_store(storage_engine& engine);

   // nuraft::log_store interface
   ulong next_slot() const override;
   ulong start_index() const override;
   nuraft::ptr<nuraft::log_entry> last_entry() const override;
   ulong append(nuraft::ptr<nuraft::log_entry>& entry) override;
   void write_at(ulong index, nuraft::ptr<nuraft::log_entry>& entry) override;
   nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>>
      log_entries(ulong start, ulong end) override;
   nuraft::ptr<nuraft::log_entry> entry_at(ulong index) override;
   void end_of_bulk_load(ulong last_idx) override {}
   bool flush() override { return true; }
   ulong last_durable_index() override { return next_slot() - 1; }

private:
   storage_engine& engine_;
   ulong start_idx_;  // first valid log index (after compaction)

   std::string encode_log_key(ulong index) const;
   ulong decode_log_key(const std::string& key) const;
};

// --- raft adapter (main entry point) ---
class raft_adapter
{
public:
   typedef std::function<void(bool is_leader)> leader_change_callback;
   typedef std::function<void(const raft_log_entry& entry)> apply_callback;

   raft_adapter(boost::asio::io_service& ios,
                int server_id,
                const std::string& endpoint,
                const std::string& raft_data_path,
                storage_engine& engine,
                const apply_callback& on_apply,
                const leader_change_callback& on_leader_change);

   ~raft_adapter();

   // start the Raft node
   void start(const std::vector<std::pair<int, std::string>>& cluster_nodes);

   // stop the Raft node
   void stop();

   // propose a new log entry (only succeeds on leader)
   bool propose(const raft_log_entry& entry);

   // check if this node is the current leader
   bool is_leader() const;

private:
   boost::asio::io_service& ios_;
   int server_id_;
   std::string endpoint_;
   std::string raft_data_path_;

   nuraft::ptr<raft_state_mgr> state_mgr_;
   nuraft::ptr<raft_log_store> log_store_;

   apply_callback on_apply_;
   leader_change_callback on_leader_change_;

   nuraft::ptr<nuraft::raft_server> raft_server_;
   nuraft::raft_params params_;
};

} // darner

#endif // __DARNER_RAFT_ADAPTER_H__
