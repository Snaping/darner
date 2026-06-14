#include "darner/raft/raft_state_machine.h"

#include <cstring>

using namespace std;
using namespace nuraft;

namespace darner {

raft_state_machine::raft_state_machine(const apply_callback& cb)
: apply_cb_(cb),
  last_committed_idx_(0)
{
}

ptr<buffer> raft_state_machine::commit(const ulong log_idx, buffer& data)
{
   // deserialize the log entry and apply it
   string serialized(reinterpret_cast<const char*>(data.data()), data.size());
   raft_log_entry entry = raft_log_entry::deserialize(serialized);

   {
      lock_guard<mutex> lock(mutex_);
      last_committed_idx_ = log_idx;
   }

   // apply to local queues
   // note: this is called from NuRaft's background thread
   // the apply callback should marshal to the main io_service thread
   apply_cb_(entry);

   return nullptr;
}

ptr<buffer> raft_state_machine::pre_commit(const ulong log_idx, buffer& data)
{
   // no pre-commit logic needed for darner
   return nullptr;
}

void raft_state_machine::rollback(const ulong log_idx, buffer& data)
{
   // darner doesn't support rollback of queue operations
   // in practice, this should be rare (only during leader changes)
}

void raft_state_machine::save_logical_snp_obj(snapshot& s,
                                               ulong& obj_id,
                                               buffer& data,
                                               bool is_first_obj,
                                               bool is_last_obj)
{
   // snapshot support: save snapshot data
   // TODO: implement full snapshot persistence
}

bool raft_state_machine::apply_snapshot(snapshot& s)
{
   // TODO: implement snapshot application
   {
      lock_guard<mutex> lock(mutex_);
      last_committed_idx_ = s.get_last_log_idx();
   }
   return true;
}

int raft_state_machine::read_logical_snp_obj(snapshot& s,
                                              void*& user_snp_ctx,
                                              ulong obj_id,
                                              ptr<buffer>& data_out,
                                              bool& is_last_obj)
{
   // TODO: implement snapshot reading
   data_out = buffer::alloc(0);
   is_last_obj = true;
   return 0;
}

ulong raft_state_machine::last_commit_index()
{
   lock_guard<mutex> lock(mutex_);
   return last_committed_idx_;
}

void raft_state_machine::create_snapshot(snapshot& s,
                                          async_result<bool>::handler_type& when_done)
{
   // TODO: implement snapshot creation
   // for now, just report success
   ptr<std::exception> except(nullptr);
   bool ret = true;
   when_done(ret, except);
}

} // darner
