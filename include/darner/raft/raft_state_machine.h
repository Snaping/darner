#ifndef __DARNER_RAFT_STATE_MACHINE_H__
#define __DARNER_RAFT_STATE_MACHINE_H__

#include <functional>
#include <mutex>

#include <libnuraft/nuraft.hxx>

#include "darner/raft/raft_adapter.h"

namespace darner {

/*
 * implements nuraft::state_machine to apply committed Raft log entries
 * to the local queue storage.
 *
 * when a log entry is committed (majority replicated), the state machine
 * deserializes the entry and applies it to the local queues via the
 * apply callback (which calls queue::push, queue::flush, etc.)
 *
 * thread safety: commit() is called from NuRaft's background thread.
 * the apply callback must marshal work to the main io_service thread
 * using boost::asio::post() or strand.
 */
class raft_state_machine : public nuraft::state_machine
{
public:
   typedef std::function<void(const raft_log_entry&)> apply_callback;

   raft_state_machine(const apply_callback& cb);
   ~raft_state_machine() {}

   // --- nuraft::state_machine interface ---

   nuraft::ptr<nuraft::buffer> commit(const ulong log_idx,
                                       nuraft::buffer& data) override;

   nuraft::ptr<nuraft::buffer> pre_commit(const ulong log_idx,
                                           nuraft::buffer& data) override;

   void rollback(const ulong log_idx, nuraft::buffer& data) override;

   void save_logical_snp_obj(nuraft::snapshot& s,
                              ulong& obj_id,
                              nuraft::buffer& data,
                              bool is_first_obj,
                              bool is_last_obj) override;

   bool apply_snapshot(nuraft::snapshot& s) override;

   int read_logical_snp_obj(nuraft::snapshot& s,
                             void*& user_snp_ctx,
                             ulong obj_id,
                             nuraft::ptr<nuraft::buffer>& data_out,
                             bool& is_last_obj) override;

   ulong last_commit_index() override;

   void create_snapshot(nuraft::snapshot& s,
                         nuraft::async_result<bool>::handler_type& when_done) override;

private:
   apply_callback apply_cb_;
   std::mutex mutex_;
   ulong last_committed_idx_;
};

} // darner

#endif // __DARNER_RAFT_STATE_MACHINE_H__
