#ifndef __DARNER_QUEUE_H__
#define __DARNER_QUEUE_H__

#include <set>
#include <string>
#include <sstream>
#include <memory>
#include <utility>

#include <boost/array.hpp>
#include <boost/ptr_container/ptr_list.hpp>
#include <boost/asio.hpp>
#include <boost/function.hpp>
#include <boost/date_time/posix_time/posix_time.hpp>
#include <boost/enable_shared_from_this.hpp>
#include <boost/cstdint.hpp>

#include "darner/storage/storage_engine.h"
#include "darner/queue/priority_queue.h"

namespace darner {

class timing_wheel; // forward declaration

/*
 * queue is a fifo queue that is O(log(queue size / cache size)) for pushing/popping.  it boasts these features:
 *
 * - an evented wait semantic for queue poppers
 * - popping is two-phase with a begin and an end. ending a pop can either erase it or return it back to the queue.
 * - large items are streamed in a chunk at a time
 * - optional priority scheduling (8 levels) and delayed delivery
 *
 * all queue methods are synchronous except for wait(), which starts an async timer on the provided io_service.
 *
 * queue is not thread-safe, it assumes a single-thread calling and operating the provided io_service
 */
class queue : public boost::enable_shared_from_this<queue>
{
public:

   // a queue can only ever have a backlog of 2^64 items.  so at darner's current peak throughput you can only run the
   // server for 23 million years     :(
   typedef boost::uint64_t id_type;
   typedef boost::uint64_t size_type;
   typedef boost::function<void (const boost::system::error_code& error)> wait_callback;

   // key encoding helpers.  keys are 9 bytes: [1B type][8B big-endian id]
   struct key_type
   {
      static const char KT_QUEUE = 1;
      static const char KT_CHUNK = 2;
      static const char KT_PRIORITY = 3;
      static const char KT_DELAY = 4;

      static std::string encode(char type, id_type id)
      {
         char buf[9];
         buf[0] = type;
         // big-endian encoding so default byte-wise comparison gives correct order
         for (int i = 7; i >= 0; --i)
         {
            buf[1 + i] = static_cast<char>(id & 0xFF);
            id >>= 8;
         }
         return std::string(buf, 9);
      }

      static std::pair<char, id_type> decode(const std::string& s)
      {
         id_type id = 0;
         for (int i = 0; i < 8; ++i)
            id = (id << 8) | static_cast<unsigned char>(s[1 + i]);
         return std::make_pair(s[0], id);
      }
   };

   // queue item points to chunk item via a small metadata header
   class header_type
   {
   public:

      header_type() : beg(0), end(1), size(0) {}
      header_type(id_type _beg, id_type _end, size_type _size)
      : beg(_beg), end(_end), size(_size) {}
      header_type(const std::string& buf)
      {
         *this = *reinterpret_cast<const header_type*>(buf.c_str());
      }

      id_type beg;
      id_type end;
      size_type size;

      void str(std::string& out) const;
   };

   // open or create the queue at the path, using the given storage engine
   queue(boost::asio::io_service& ios, const std::string& path, std::unique_ptr<storage_engine> engine);

   // destruct the queue, and delete the journal if destroy() was called
   ~queue();

   // wait up to wait_ms milliseconds for an item to become available, then call cb with success or timeout
   void wait(size_type wait_ms, const wait_callback& cb);

   // delete the journal upon destruction
   void destroy();

   // returns the number of items in the queue
   size_type count() const;

   // writes out stats (stuff like queue count) to a stream
   void write_stats(const std::string& name, std::ostringstream& out) const;

protected:

   friend class iqstream;
   friend class oqstream;

   // queue methods aren't meant to be used directly.  instead create an iqstream or oqstream to use it

   /*
    * pushes an item to to the queue.
    */
   void push(id_type& result, const std::string& item, bool sync);

   /*
    * pushes a header to to the queue.  a header points to a range of chunks in a multi-chunk item.
    */
   void push(id_type& result, const header_type& header, bool sync);

   /*
    * pushes an item with priority and/or delay.
    * priority: 0 = normal FIFO, 1-7 = priority level (higher = more important)
    * delay_ms: 0 = immediate, >0 = delayed delivery
    * tw: shared timing wheel for delayed messages (required if delay_ms > 0)
    */
   void push(id_type& result, const std::string& item, bool sync,
             unsigned int priority, boost::uint32_t delay_ms, timing_wheel* tw);

   /*
    * called by timing wheel when a delayed message expires.
    * moves the message from delay storage to the appropriate ready queue.
    */
   void on_delay_expired(id_type delay_id);

   /*
    * begins popping an item.  if no items are available, immediately returns false.  once an item pop is begun,
    * it is owned solely by the caller, and must eventually be pop_ended.  pop_begin is constant time.
    */
   bool pop_begin(id_type& result);

   /*
    * once has a pop has begun, call pop_read.  if the item is just one chunk (end - beg < 2), result_item will be
    * immediately populated, otherwise fetch the chunks in the header's range [beg, end).
    */
   void pop_read(std::string& result_item, header_type& result_header, id_type id);

   /*
    * finishes the popping of an item.  if erase = true, deletes the dang ol' item, otherwise returns it
    * back to its position near the tail of the queue.  closing an item with erase = true is constant time, but
    * closing an item with erase = false could take logn time and linear memory for # returned items.
    *
    * the simplest way to address this is to limit the number of items that can be opened at once.
    */
   void pop_end(bool erase, id_type id, const header_type& header);

   // chunk methods:

   /*
    * returns to a header a range of reserved chunks
    */
   void reserve_chunks(header_type& result, size_type count);

   /*
    * writes a chunk
    */
   void write_chunk(const std::string& chunk, id_type chunk_key);

   /*
    * reads a chunk
    */
   void read_chunk(std::string& result, id_type chunk_key);

   /*
    * removes all chunks referred to by a header.  use this when aborting a multi-chunk push.
    */
   void erase_chunks(const header_type& header);

private:

   // ties a set of results to a deadline timer
   struct waiter
   {
      waiter(boost::asio::io_service& ios, size_type wait_ms, const wait_callback& _cb)
      : cb(_cb),
        timer(ios, boost::posix_time::milliseconds(wait_ms))
      {
      }

      wait_callback cb;
      boost::asio::deadline_timer timer;
   };

   // any operation that adds to the queue should crank a wakeup
   void wake_up();

   // fires either if timer times out or is canceled
   void waiter_wakeup(const boost::system::error_code& e, boost::ptr_list<waiter>::iterator waiter_it);

   // compact the underlying journal, discarding deleted items
   void compact();

   std::unique_ptr<storage_engine> engine_;
   priority_queue pq_;  // priority queue for priority messages

   // journal has queue keys, chunk keys, priority keys, and delay keys
   // layout of queue keys in journal is:
   // --- < opened/returned > --- | TAIL | --- < enqueued > --- | HEAD |
   // enqueued items are pushed to head and popped from tail
   // opened are held by a handler (via the key) and not finished yet
   // returned items were released by a connection but not deleted, and behave like enqueued items
   // layout of chunk store in journal is:
   // --- < stored > --- | HEAD |

   id_type queue_head_;
   id_type queue_tail_;
   id_type chunks_head_;
   id_type delay_head_;  // next id for delayed messages

   size_type items_open_; // an open item is < TAIL but not in returned_
   size_type bytes_evicted_; // after we've evicted 32MB from the journal, compress that evicted range

   std::set<id_type> returned_; // items < TAIL that were reserved but later returned (not popped)

   bool destroy_; // if true, we will delete the journal upon destruction

   boost::ptr_list<waiter> waiters_;
   boost::ptr_list<waiter>::iterator wake_up_it_;

   boost::asio::io_service& ios_;
   std::string path_;
};

} // darner

#endif // __DARNER_QUEUE_H__
