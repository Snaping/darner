#ifndef __DARNER_TIMING_WHEEL_H__
#define __DARNER_TIMING_WHEEL_H__

#include <vector>
#include <string>
#include <functional>

#include <boost/asio.hpp>
#include <boost/date_time/posix_time/posix_time.hpp>
#include <boost/cstdint.hpp>

namespace darner {

/*
 * a message reference stored in the timing wheel slots
 */
struct timed_message
{
   std::string queue_name;
   boost::uint64_t message_id;
   unsigned int priority;       // 0-7
   boost::posix_time::ptime deliver_at;  // absolute delivery time
};

/*
 * hierarchical timing wheel for delayed message delivery.
 *
 * 4 levels:
 *   Level 0: 256 slots x 10ms   = 2.56s
 *   Level 1: 256 slots x 2.56s  = ~10.9min
 *   Level 2: 256 slots x 10.9min = ~46.6h
 *   Level 3: 64  slots x 46.6h  = ~124 days
 *
 * tick interval: 10ms, driven by boost::asio::deadline_timer.
 *
 * when a message's delay expires, the callback is invoked to make it consumable.
 * the callback runs on the io_service thread (single-threaded event loop).
 *
 * not thread-safe; assumes single-threaded operation on the io_service.
 */
class timing_wheel
{
public:
   typedef std::function<void(const timed_message&)> expire_callback;

   static const int TICK_MS = 10;
   static const int LEVEL0_SLOTS = 256;
   static const int LEVEL1_SLOTS = 256;
   static const int LEVEL2_SLOTS = 256;
   static const int LEVEL3_SLOTS = 64;

   // create a timing wheel attached to the given io_service.
   // cb is called when a message's delay expires and it becomes consumable.
   timing_wheel(boost::asio::io_service& ios, const expire_callback& cb);
   ~timing_wheel();

   // schedule a message for delayed delivery.
   // delay_ms: milliseconds from now until the message becomes consumable.
   // if delay_ms is 0, the callback fires immediately (next tick).
   void schedule(const std::string& queue_name, boost::uint64_t message_id,
                 unsigned int priority, boost::uint32_t delay_ms);

   // start the tick timer (call once after construction)
   void start();

   // stop the tick timer
   void stop();

   // number of pending (not yet expired) messages
   size_t pending_count() const { return pending_count_; }

private:
   void on_tick(const boost::system::error_code& e);
   void cascade(int level);
   void expire_slot(const std::vector<timed_message>& slot);

   // place a message into the appropriate slot based on deliver_at
   void place(const timed_message& msg);

   // compute which level and slot a message belongs to, given current tick
   void compute_position(const boost::posix_time::ptime& deliver_at,
                         int& level, int& slot) const;

   typedef std::vector<timed_message> slot_type;

   // wheels
   std::vector<slot_type> wheel0_;  // LEVEL0_SLOTS
   std::vector<slot_type> wheel1_;  // LEVEL1_SLOTS
   std::vector<slot_type> wheel2_;  // LEVEL2_SLOTS
   std::vector<slot_type> wheel3_;  // LEVEL3_SLOTS

   int tick_;          // current tick count (monotonically increasing)
   size_t pending_count_;

   expire_callback cb_;
   boost::asio::deadline_timer timer_;
   bool running_;
};

} // darner

#endif // __DARNER_TIMING_WHEEL_H__
