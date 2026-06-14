#include "darner/queue/priority_queue.h"

#include <stdexcept>
#include <algorithm>

using namespace std;

namespace darner {

priority_queue::priority_queue()
: dequeue_count_(0),
  aging_interval_(DEFAULT_AGING_INTERVAL),
  aging_boost_(0),
  initialized_(false)
{
   for (int i = 0; i < NUM_PRIORITIES; ++i)
   {
      states_[i].head = 0;
      states_[i].tail = 0;
   }
}

priority_queue::~priority_queue()
{
}

string priority_queue::encode_key(unsigned int priority, boost::uint64_t id)
{
   char buf[10];
   buf[0] = KT_PRIORITY;
   buf[1] = static_cast<char>(priority & 0x07);
   // big-endian encoding
   for (int i = 7; i >= 0; --i)
   {
      buf[2 + i] = static_cast<char>(id & 0xFF);
      id >>= 8;
   }
   return string(buf, 10);
}

void priority_queue::decode_key(const string& key, unsigned int& priority, boost::uint64_t& id)
{
   priority = static_cast<unsigned char>(key[1]) & 0x07;
   id = 0;
   for (int i = 0; i < 8; ++i)
      id = (id << 8) | static_cast<unsigned char>(key[2 + i]);
}

void priority_queue::init(storage_engine& engine)
{
   // scan the storage engine to find head and tail for each priority level
   unique_ptr<storage_iterator> it = engine.new_iterator();

   for (int p = 0; p < NUM_PRIORITIES; ++p)
   {
      string first_key = encode_key(p, 0);
      it->seek(first_key);

      if (it->valid())
      {
         unsigned int found_priority;
         boost::uint64_t found_id;
         decode_key(it->key(), found_priority, found_id);

         if (found_priority == static_cast<unsigned int>(p))
         {
            states_[p].tail = found_id;

            // find the last key for this priority level
            string next_priority_key = encode_key(p + 1, 0);
            it->seek(next_priority_key);
            if (it->valid())
            {
               it->prev();
            }
            else
            {
               it->seek_to_last();
            }

            if (it->valid())
            {
               decode_key(it->key(), found_priority, found_id);
               if (found_priority == static_cast<unsigned int>(p))
                  states_[p].head = found_id + 1;
               else
                  states_[p].head = states_[p].tail; // empty
            }
         }
      }
   }

   initialized_ = true;
}

boost::uint64_t priority_queue::enqueue(storage_engine& engine, unsigned int priority,
                                        const string& value, bool sync)
{
   if (priority >= NUM_PRIORITIES)
      priority = NUM_PRIORITIES - 1;

   boost::uint64_t id = states_[priority].head;
   string key = encode_key(priority, id);

   engine.put(key, value, sync);
   states_[priority].head = id + 1;

   return id;
}

bool priority_queue::dequeue(storage_engine& engine, string& result_value,
                             unsigned int& result_priority, boost::uint64_t& result_id)
{
   // apply aging periodically
   ++dequeue_count_;
   if (aging_interval_ > 0 && dequeue_count_ % aging_interval_ == 0)
      apply_aging();

   // try from highest effective priority to lowest
   // build a sorted list of (effective_priority, base_priority)
   pair<unsigned int, unsigned int> order[NUM_PRIORITIES];
   for (int i = 0; i < NUM_PRIORITIES; ++i)
   {
      order[i].first = effective_priority(i);  // effective priority
      order[i].second = i;                      // base priority
   }

   // sort by effective priority descending (stable sort to preserve FIFO within same level)
   stable_sort(order, order + NUM_PRIORITIES,
      [](const pair<unsigned int, unsigned int>& a, const pair<unsigned int, unsigned int>& b) {
         return a.first > b.first;
      });

   for (int i = 0; i < NUM_PRIORITIES; ++i)
   {
      unsigned int p = order[i].second;
      if (!states_[p].empty())
      {
         string key = encode_key(p, states_[p].tail);
         if (engine.get(key, result_value))
         {
            result_priority = p;
            result_id = states_[p].tail;

            // remove from storage
            engine.remove(key);
            states_[p].tail++;

            return true;
         }
         else
         {
            // key missing - advance tail to skip it
            states_[p].tail++;
            continue;
         }
      }
   }

   return false;
}

bool priority_queue::peek(storage_engine& engine, string& result_value,
                          unsigned int& result_priority)
{
   // same as dequeue but without removing
   for (int p = NUM_PRIORITIES - 1; p >= 0; --p)
   {
      if (!states_[p].empty())
      {
         string key = encode_key(p, states_[p].tail);
         if (engine.get(key, result_value))
         {
            result_priority = p;
            return true;
         }
      }
   }
   return false;
}

boost::uint64_t priority_queue::count() const
{
   boost::uint64_t total = 0;
   for (int i = 0; i < NUM_PRIORITIES; ++i)
      total += states_[i].count();
   return total;
}

boost::uint64_t priority_queue::count(unsigned int priority) const
{
   if (priority >= NUM_PRIORITIES)
      return 0;
   return states_[priority].count();
}

void priority_queue::apply_aging()
{
   // increase the aging boost - every aging_interval_ dequeues,
   // bump the boost by 1 (capped at NUM_PRIORITIES - 1)
   if (aging_boost_ < NUM_PRIORITIES - 1)
      ++aging_boost_;
}

unsigned int priority_queue::effective_priority(unsigned int base_priority) const
{
   unsigned int eff = base_priority + aging_boost_;
   return eff >= NUM_PRIORITIES ? NUM_PRIORITIES - 1 : eff;
}

} // darner
