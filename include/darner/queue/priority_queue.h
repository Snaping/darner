#ifndef __DARNER_PRIORITY_QUEUE_H__
#define __DARNER_PRIORITY_QUEUE_H__

#include <array>
#include <set>
#include <string>
#include <utility>

#include <boost/cstdint.hpp>

#include "darner/storage/storage_engine.h"

namespace darner {

/*
 * persistent priority queue with 8 priority levels (0-7).
 * higher numeric value = higher priority.
 *
 * each priority level is an independent FIFO backed by the storage engine.
 * keys are encoded as: [1B type=3][1B priority][8B big-endian id]
 * so the default byte-wise sort gives correct ordering within each priority.
 *
 * aging mechanism:
 * every `aging_interval` dequeue operations, the effective priority of all
 * messages in lower-priority buckets is boosted by 1 (capped at 7).
 * this prevents starvation of low-priority messages.
 *
 * not thread-safe; assumes single-threaded operation.
 */
class priority_queue
{
public:
   static const int NUM_PRIORITIES = 8;
   static const char KT_PRIORITY = 3;
   static const boost::uint32_t DEFAULT_AGING_INTERVAL = 1000;

   priority_queue();
   ~priority_queue();

   // initialize from storage engine: scan for existing head/tail per priority
   void init(storage_engine& engine);

   // enqueue a message at the given priority level (0-7).
   // returns the assigned id.
   boost::uint64_t enqueue(storage_engine& engine, unsigned int priority,
                           const std::string& value, bool sync = false);

   // dequeue the next message. returns true if a message was available.
   // result_priority is set to the priority level the message came from.
   bool dequeue(storage_engine& engine, std::string& result_value,
                unsigned int& result_priority, boost::uint64_t& result_id);

   // peek at the highest-priority message without removing it
   bool peek(storage_engine& engine, std::string& result_value,
             unsigned int& result_priority);

   // total count across all priority levels
   boost::uint64_t count() const;

   // count for a specific priority level
   boost::uint64_t count(unsigned int priority) const;

   // set the aging interval (number of dequeues between aging boosts)
   void set_aging_interval(boost::uint32_t interval) { aging_interval_ = interval; }

   // key encoding: [1B type][1B priority][8B big-endian id]
   static std::string encode_key(unsigned int priority, boost::uint64_t id);
   static void decode_key(const std::string& key, unsigned int& priority, boost::uint64_t& id);

private:
   // apply aging: boost effective priorities periodically
   void apply_aging();

   // get effective priority after aging adjustment
   unsigned int effective_priority(unsigned int base_priority) const;

   // per-priority FIFO state
   struct fifo_state
   {
      boost::uint64_t head;  // next id to assign on enqueue
      boost::uint64_t tail;  // next id to assign on dequeue
      boost::uint64_t count() const { return head - tail; }
      bool empty() const { return head == tail; }
   };

   std::array<fifo_state, NUM_PRIORITIES> states_;
   boost::uint64_t dequeue_count_;
   boost::uint32_t aging_interval_;
   boost::uint32_t aging_boost_;  // current aging boost amount (increases with dequeue_count_)
   bool initialized_;
};

} // darner

#endif // __DARNER_PRIORITY_QUEUE_H__
