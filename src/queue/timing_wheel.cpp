#include "darner/queue/timing_wheel.h"

#include <boost/bind.hpp>

using namespace std;
using namespace boost;

namespace darner {

timing_wheel::timing_wheel(asio::io_service& ios, const expire_callback& cb)
: wheel0_(LEVEL0_SLOTS),
  wheel1_(LEVEL1_SLOTS),
  wheel2_(LEVEL2_SLOTS),
  wheel3_(LEVEL3_SLOTS),
  tick_(0),
  pending_count_(0),
  cb_(cb),
  timer_(ios, posix_time::milliseconds(TICK_MS)),
  running_(false)
{
}

timing_wheel::~timing_wheel()
{
   stop();
}

void timing_wheel::start()
{
   if (!running_)
   {
      running_ = true;
      timer_.expires_from_now(posix_time::milliseconds(TICK_MS));
      timer_.async_wait(bind(&timing_wheel::on_tick, this, asio::placeholders::error));
   }
}

void timing_wheel::stop()
{
   running_ = false;
   timer_.cancel();
}

void timing_wheel::schedule(const string& queue_name, uint64_t message_id,
                            unsigned int priority, uint32_t delay_ms)
{
   timed_message msg;
   msg.queue_name = queue_name;
   msg.message_id = message_id;
   msg.priority = priority;

   // compute absolute delivery time
   posix_time::ptime now = posix_time::microsec_clock::local_time();
   msg.deliver_at = now + posix_time::milliseconds(delay_ms);

   if (delay_ms == 0)
   {
      // fire immediately (next tick)
      cb_(msg);
      return;
   }

   place(msg);
   ++pending_count_;
}

void timing_wheel::place(const timed_message& msg)
{
   int level, slot;
   compute_position(msg.deliver_at, level, slot);

   switch (level)
   {
   case 0: wheel0_[slot].push_back(msg); break;
   case 1: wheel1_[slot].push_back(msg); break;
   case 2: wheel2_[slot].push_back(msg); break;
   case 3: wheel3_[slot].push_back(msg); break;
   default:
      // overflow - place in last slot of highest level
      wheel3_[LEVEL3_SLOTS - 1].push_back(msg);
      break;
   }
}

void timing_wheel::compute_position(const posix_time::ptime& deliver_at,
                                    int& level, int& slot) const
{
   // current time based on tick count
   posix_time::ptime now = posix_time::microsec_clock::local_time();
   posix_time::time_duration diff = deliver_at - now;
   long long diff_ms = diff.total_milliseconds();

   if (diff_ms <= 0)
   {
      level = 0;
      slot = tick_ % LEVEL0_SLOTS;
      return;
   }

   // level 0: 0 - 2559 ms (256 x 10ms)
   // level 1: 2560 - 655359 ms (256 x 2560ms)
   // level 2: 655360 - 167772159 ms (256 x 655360ms)
   // level 3: beyond that

   long long level0_range = (long long)LEVEL0_SLOTS * TICK_MS;             // 2560 ms
   long long level1_range = level0_range * LEVEL1_SLOTS;                   // 655360 ms
   long long level2_range = level1_range * LEVEL2_SLOTS;                   // ~167M ms (~46.6h)

   if (diff_ms < level0_range)
   {
      level = 0;
      slot = (tick_ + (int)(diff_ms / TICK_MS)) % LEVEL0_SLOTS;
   }
   else if (diff_ms < level1_range)
   {
      level = 1;
      slot = (int)((diff_ms - level0_range) / level0_range) % LEVEL1_SLOTS;
   }
   else if (diff_ms < level2_range)
   {
      level = 2;
      slot = (int)((diff_ms - level1_range) / level1_range) % LEVEL2_SLOTS;
   }
   else
   {
      level = 3;
      slot = (int)((diff_ms - level2_range) / level2_range) % LEVEL3_SLOTS;
   }
}

void timing_wheel::on_tick(const system::error_code& e)
{
   if (e || !running_)
      return;

   ++tick_;

   // cascade higher levels when we wrap around
   if (tick_ % LEVEL0_SLOTS == 0)
   {
      cascade(1);
      if ((tick_ / LEVEL0_SLOTS) % LEVEL1_SLOTS == 0)
      {
         cascade(2);
         if ((tick_ / (LEVEL0_SLOTS * LEVEL1_SLOTS)) % LEVEL2_SLOTS == 0)
            cascade(3);
      }
   }

   // expire messages in current level 0 slot
   int current_slot = tick_ % LEVEL0_SLOTS;
   if (!wheel0_[current_slot].empty())
   {
      slot_type expired;
      expired.swap(wheel0_[current_slot]);
      expire_slot(expired);
   }

   // re-arm timer
   timer_.expires_from_now(posix_time::milliseconds(TICK_MS));
   timer_.async_wait(bind(&timing_wheel::on_tick, this, asio::placeholders::error));
}

void timing_wheel::cascade(int level)
{
   vector<slot_type>* wheel;
   int slot;

   switch (level)
   {
   case 1:
      wheel = &wheel1_;
      slot = (tick_ / LEVEL0_SLOTS) % LEVEL1_SLOTS;
      break;
   case 2:
      wheel = &wheel2_;
      slot = (tick_ / (LEVEL0_SLOTS * LEVEL1_SLOTS)) % LEVEL2_SLOTS;
      break;
   case 3:
      wheel = &wheel3_;
      slot = (tick_ / (LEVEL0_SLOTS * LEVEL1_SLOTS * LEVEL2_SLOTS)) % LEVEL3_SLOTS;
      break;
   default:
      return;
   }

   if (!(*wheel)[slot].empty())
   {
      slot_type items;
      items.swap((*wheel)[slot]);
      for (size_t i = 0; i < items.size(); ++i)
         place(items[i]); // re-place into lower level
   }
}

void timing_wheel::expire_slot(const vector<timed_message>& slot)
{
   for (size_t i = 0; i < slot.size(); ++i)
   {
      cb_(slot[i]);
      if (pending_count_ > 0)
         --pending_count_;
   }
}

} // darner
