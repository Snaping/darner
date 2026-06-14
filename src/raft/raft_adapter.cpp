#include "darner/raft/raft_adapter.h"

#include <cstring>
#include <fstream>

#include <boost/filesystem/operations.hpp>

using namespace std;
using namespace boost;
using namespace nuraft;

namespace darner {

// --- raft_log_entry serialization ---

string raft_log_entry::serialize() const
{
   string result;
   // format: [1B cmd][4B priority][4B delay_ms][8B id]
   //         [2B queue_name_len][queue_name][4B data_len][data]
   result.push_back(static_cast<char>(cmd));

   char buf[4];
   memcpy(buf, &priority, 4);
   result.append(buf, 4);
   memcpy(buf, &delay_ms, 4);
   result.append(buf, 4);

   char buf8[8];
   memcpy(buf8, &id, 8);
   result.append(buf8, 8);

   uint16_t qname_len = static_cast<uint16_t>(queue_name.size());
   memcpy(buf, &qname_len, 2);
   result.append(buf, 2);
   result.append(queue_name);

   uint32_t data_len = static_cast<uint32_t>(data.size());
   memcpy(buf, &data_len, 4);
   result.append(buf, 4);
   result.append(data);

   return result;
}

raft_log_entry raft_log_entry::deserialize(const string& s)
{
   raft_log_entry entry;
   size_t pos = 0;

   entry.cmd = static_cast<command_type>(s[pos++]);

   memcpy(&entry.priority, s.data() + pos, 4); pos += 4;
   memcpy(&entry.delay_ms, s.data() + pos, 4); pos += 4;
   memcpy(&entry.id, s.data() + pos, 8); pos += 8;

   uint16_t qname_len;
   memcpy(&qname_len, s.data() + pos, 2); pos += 2;
   entry.queue_name = s.substr(pos, qname_len); pos += qname_len;

   uint32_t data_len;
   memcpy(&data_len, s.data() + pos, 4); pos += 4;
   entry.data = s.substr(pos, data_len);

   return entry;
}

// --- raft_state_mgr ---

raft_state_mgr::raft_state_mgr(int server_id, const string& endpoint,
                               const string& raft_data_path)
: server_id_(server_id),
  endpoint_(endpoint),
  raft_data_path_(raft_data_path)
{
   cur_state_ = cs_new<srv_state>();
   cur_state_->set_term(0);
   cur_state_->set_voted_for(-1);

   boost::filesystem::create_directories(raft_data_path);
}

ptr<cluster_config> raft_state_mgr::load_config()
{
   if (cur_config_)
      return cur_config_;

   string config_path = raft_data_path_ + "/cluster_config";
   ifstream in(config_path.c_str());
   if (in)
   {
      // parse simple format: server_id endpoint (one per line)
      cur_config_ = cs_new<cluster_config>(0, 0);
      int id;
      string ep;
      while (in >> id >> ep)
      {
         ptr<srv_config> sc = cs_new<srv_config>(id, ep);
         cur_config_->get_servers().push_back(sc);
      }
   }
   else
   {
      // default: single node
      cur_config_ = cs_new<cluster_config>(0, 0);
      ptr<srv_config> sc = cs_new<srv_config>(server_id_, endpoint_);
      cur_config_->get_servers().push_back(sc);
   }

   return cur_config_;
}

void raft_state_mgr::save_config(const cluster_config& config)
{
   cur_config_ = cs_new<cluster_config>(config.get_log_idx(), config.get_prev_log_idx());
   for (auto& srv : config.get_servers())
   {
      ptr<srv_config> sc = cs_new<srv_config>(srv->get_id(), srv->get_endpoint());
      cur_config_->get_servers().push_back(sc);
   }

   string config_path = raft_data_path_ + "/cluster_config";
   ofstream out(config_path.c_str());
   for (auto& srv : cur_config_->get_servers())
      out << srv->get_id() << " " << srv->get_endpoint() << "\n";
}

void raft_state_mgr::save_state(const srv_state& state)
{
   cur_state_ = cs_new<srv_state>();
   cur_state_->set_term(state.get_term());
   cur_state_->set_voted_for(state.get_voted_for());

   string state_path = raft_data_path_ + "/server_state";
   ofstream out(state_path.c_str(), ios::binary);
   ulong term = state.get_term();
   int voted = state.get_voted_for();
   out.write(reinterpret_cast<const char*>(&term), sizeof(term));
   out.write(reinterpret_cast<const char*>(&voted), sizeof(voted));
}

ptr<srv_state> raft_state_mgr::read_state()
{
   string state_path = raft_data_path_ + "/server_state";
   ifstream in(state_path.c_str(), ios::binary);
   if (in)
   {
      ulong term;
      int voted;
      in.read(reinterpret_cast<char*>(&term), sizeof(term));
      in.read(reinterpret_cast<char*>(&voted), sizeof(voted));
      cur_state_->set_term(term);
      cur_state_->set_voted_for(voted);
   }
   return cur_state_;
}

ptr<log_store> raft_state_mgr::load_log_store()
{
   // log_store is set externally via raft_adapter
   return nullptr;
}

void raft_state_mgr::set_cluster_config(const vector<pair<int, string>>& nodes)
{
   cur_config_ = cs_new<cluster_config>(0, 0);
   for (auto& node : nodes)
   {
      ptr<srv_config> sc = cs_new<srv_config>(node.first, node.second);
      cur_config_->get_servers().push_back(sc);
   }
}

bool raft_state_mgr::is_leader() const
{
   return false; // determined by raft_server_, not state_mgr
}

// --- raft_log_store ---

raft_log_store::raft_log_store(storage_engine& engine)
: engine_(engine),
  start_idx_(1)
{
   // find start index from existing data
   unique_ptr<storage_iterator> it = engine_.new_iterator();
   it->seek(encode_log_key(0));
   if (it->valid())
      start_idx_ = decode_log_key(it->key());
}

string raft_log_store::encode_log_key(ulong index) const
{
   char buf[9];
   buf[0] = 'R'; // Raft log prefix
   for (int i = 7; i >= 0; --i)
   {
      buf[1 + i] = static_cast<char>(index & 0xFF);
      index >>= 8;
   }
   return string(buf, 9);
}

ulong raft_log_store::decode_log_key(const string& key) const
{
   ulong index = 0;
   for (int i = 0; i < 8; ++i)
      index = (index << 8) | static_cast<unsigned char>(key[1 + i]);
   return index;
}

ulong raft_log_store::next_slot() const
{
   unique_ptr<storage_iterator> it = const_cast<storage_engine&>(engine_).new_iterator();
   it->seek_to_last();
   if (it->valid() && it->key()[0] == 'R')
      return decode_log_key(it->key()) + 1;
   return start_idx_;
}

ulong raft_log_store::start_index() const
{
   return start_idx_;
}

ptr<log_entry> raft_log_store::last_entry() const
{
   unique_ptr<storage_iterator> it = const_cast<storage_engine&>(engine_).new_iterator();
   it->seek_to_last();
   if (it->valid() && it->key()[0] == 'R')
   {
      string val = it->value();
      // deserialize: [8B term][1B type][data]
      ulong term;
      memcpy(&term, val.data(), 8);
      log_val_type type = static_cast<log_val_type>(val[8]);
      ptr<buffer> data = buffer::alloc(val.size() - 9);
      memcpy(data->data(), val.data() + 9, val.size() - 9);
      return cs_new<log_entry>(term, data, type);
   }
   return cs_new<log_entry>(0, buffer::alloc(0));
}

ulong raft_log_store::append(ptr<log_entry>& entry)
{
   ulong idx = next_slot();
   string key = encode_log_key(idx);

   // serialize: [8B term][1B type][data]
   string val;
   ulong term = entry->get_term();
   char buf[8];
   memcpy(buf, &term, 8);
   val.append(buf, 8);
   val.push_back(static_cast<char>(entry->get_val_type()));
   val.append(reinterpret_cast<const char*>(entry->get_buf().data()),
              entry->get_buf().size());

   engine_.put(key, val);
   return idx;
}

void raft_log_store::write_at(ulong index, ptr<log_entry>& entry)
{
   // truncate all entries from index onwards
   unique_ptr<storage_iterator> it = engine_.new_iterator();
   it->seek(encode_log_key(index));
   unique_ptr<write_batch> batch = engine_.new_write_batch();
   while (it->valid() && it->key()[0] == 'R')
   {
      batch->remove(it->key());
      it->next();
   }
   engine_.apply_write_batch(*batch);

   // append the new entry
   string key = encode_log_key(index);
   string val;
   ulong term = entry->get_term();
   char buf[8];
   memcpy(buf, &term, 8);
   val.append(buf, 8);
   val.push_back(static_cast<char>(entry->get_val_type()));
   val.append(reinterpret_cast<const char*>(entry->get_buf().data()),
              entry->get_buf().size());
   engine_.put(key, val);
}

ptr<vector<ptr<log_entry>>> raft_log_store::log_entries(ulong start, ulong end)
{
   ptr<vector<ptr<log_entry>>> result = cs_new<vector<ptr<log_entry>>>();
   unique_ptr<storage_iterator> it = engine_.new_iterator();
   it->seek(encode_log_key(start));

   while (it->valid() && it->key()[0] == 'R')
   {
      ulong idx = decode_log_key(it->key());
      if (idx >= end)
         break;

      string val = it->value();
      ulong term;
      memcpy(&term, val.data(), 8);
      log_val_type type = static_cast<log_val_type>(val[8]);
      ptr<buffer> data = buffer::alloc(val.size() - 9);
      memcpy(data->data(), val.data() + 9, val.size() - 9);
      result->push_back(cs_new<log_entry>(term, data, type));

      it->next();
   }

   return result;
}

ptr<log_entry> raft_log_store::entry_at(ulong index)
{
   string key = encode_log_key(index);
   string val;
   if (!engine_.get(key, val))
      return nullptr;

   ulong term;
   memcpy(&term, val.data(), 8);
   log_val_type type = static_cast<log_val_type>(val[8]);
   ptr<buffer> data = buffer::alloc(val.size() - 9);
   memcpy(data->data(), val.data() + 9, val.size() - 9);
   return cs_new<log_entry>(term, data, type);
}

// --- raft_adapter ---

raft_adapter::raft_adapter(boost::asio::io_service& ios,
                           int server_id,
                           const string& endpoint,
                           const string& raft_data_path,
                           storage_engine& engine,
                           const apply_callback& on_apply,
                           const leader_change_callback& on_leader_change)
: ios_(ios),
  server_id_(server_id),
  endpoint_(endpoint),
  raft_data_path_(raft_data_path),
  state_mgr_(cs_new<raft_state_mgr>(server_id, endpoint, raft_data_path)),
  log_store_(cs_new<raft_log_store>(engine)),
  on_apply_(on_apply),
  on_leader_change_(on_leader_change)
{
}

raft_adapter::~raft_adapter()
{
   stop();
}

void raft_adapter::start(const vector<pair<int, string>>& cluster_nodes)
{
   state_mgr_->set_cluster_config(cluster_nodes);

   // configure raft parameters
   params_.heart_beat_interval_ = 50;     // 50ms heartbeat
   params_.election_timeout_lower_bound_ = 150;
   params_.election_timeout_upper_bound_ = 300;
   params_.max_append_size_ = 100;
   params_.snapshot_distance_ = 10000;

   // TODO: initialize raft_server_ with NuRaft's launcher
   // This requires implementing the rpc_listener and rpc_client
   // which need deeper NuRaft integration. For now, this provides
   // the framework for integration.
   //
   // raft_server_ = nuraft::raft_server::init(
   //    state_mgr_, log_store_, state_machine_, ...);
}

void raft_adapter::stop()
{
   // raft_server_->shutdown();
}

bool raft_adapter::propose(const raft_log_entry& entry)
{
   if (!is_leader())
      return false;

   string serialized = entry.serialize();
   ptr<buffer> data = buffer::alloc(serialized.size());
   memcpy(data->data(), serialized.data(), serialized.size());

   // raft_server_->append_log(data);
   // For now, apply locally (single-node mode)
   on_apply_(entry);
   return true;
}

bool raft_adapter::is_leader() const
{
   // In single-node mode, always leader
   // With cluster: return raft_server_->is_leader();
   return true;
}

} // darner
