#include "darner/queue/queue.h"

#include <boost/bind.hpp>
#include <boost/lexical_cast.hpp>
#include <boost/filesystem/operations.hpp>

#include "darner/util/log.h"
#include "darner/queue/timing_wheel.h"

using namespace std;
using namespace boost;

namespace darner {

queue::queue(asio::io_service& ios, const string& path, unique_ptr<storage_engine> engine)
: queue_head_(0),
  queue_tail_(0),
  chunks_head_(0),
  delay_head_(0),
  items_open_(0),
  bytes_evicted_(0),
  destroy_(false),
  wake_up_it_(waiters_.begin()),
  engine_(std::move(engine)),
  ios_(ios),
  path_(path)
{
   engine_->open(path, true);

   // initialize priority queue from existing data
   pq_.init(*engine_);

   // get head and tail of queue
   unique_ptr<storage_iterator> it = engine_->new_iterator();

   // seek to first queue key (type=KT_QUEUE, id=0)
   it->seek(key_type::encode(key_type::KT_QUEUE, 0));
   if (it->valid())
   {
      pair<char, id_type> decoded = key_type::decode(it->key());
      if (decoded.first == key_type::KT_QUEUE)
         queue_tail_ = decoded.second;

      // seek to first chunk key
      it->seek(key_type::encode(key_type::KT_CHUNK, 0));
      if (!it->valid())
      {
         // no chunks - last key in db should be last queue entry
         it->seek_to_last();
         if (it->valid())
         {
            pair<char, id_type> last = key_type::decode(it->key());
            if (last.first == key_type::KT_QUEUE)
               queue_head_ = last.second + 1;
         }
      }
      else // we have chunks!  so fetch the key before the first chunk (last queue entry) and chunks head
      {
         it->prev();
         if (it->valid())
         {
            pair<char, id_type> prev = key_type::decode(it->key());
            if (prev.first == key_type::KT_QUEUE)
               queue_head_ = prev.second + 1;
         }
         it->seek_to_last();
         if (it->valid())
         {
            pair<char, id_type> last = key_type::decode(it->key());
            chunks_head_ = last.second + 1;
         }
      }
   }

   // scan for delay head
   it->seek(key_type::encode(key_type::KT_DELAY, 0));
   if (it->valid())
   {
      pair<char, id_type> decoded = key_type::decode(it->key());
      if (decoded.first == key_type::KT_DELAY)
      {
         // find last delay key
         it->seek_to_last();
         if (it->valid())
         {
            pair<char, id_type> last = key_type::decode(it->key());
            if (last.first == key_type::KT_DELAY)
               delay_head_ = last.second + 1;
         }
      }
   }
}

queue::~queue()
{
   engine_->close();
   if (destroy_)
      boost::filesystem::remove_all(path_);
}

void queue::wait(size_type wait_ms, const wait_callback& cb)
{
   ptr_list<waiter>::iterator it = waiters_.insert(waiters_.end(), new waiter(ios_, wait_ms, cb));
   if (wake_up_it_ == waiters_.end())
      wake_up_it_ = it;
   it->timer.async_wait(bind(&queue::waiter_wakeup, shared_from_this(), asio::placeholders::error, it));
}

void queue::destroy()
{
   if (destroy_)
      return; // already going to delete on dtor!

   // rename the journal dir in case the user creates a new queue with the same name before this one is destroyed
   string new_path = path_ + ".0";
   for (size_t i = 0; boost::filesystem::exists(new_path); ++i)
      new_path = path_ + "." + lexical_cast<string>(i);

   engine_->close();
   boost::filesystem::rename(path_, new_path);

   // reopen the engine at the new path (read-only effectively, will be destroyed on dtor)
   engine_->open(new_path, false);
   path_ = new_path;
   destroy_ = true;
}

queue::size_type queue::count() const
{
   return (queue_head_ - queue_tail_) + returned_.size() + pq_.count();
}

void queue::write_stats(const string& name, ostringstream& out) const
{
   out << "STAT queue_" << name << "_items " << count() << "\r\n";
   out << "STAT queue_" << name << "_waiters " << waiters_.size() << "\r\n";
   out << "STAT queue_" << name << "_open_transactions " << items_open_ << "\r\n";
   out << "STAT queue_" << name << "_priority_items " << pq_.count() << "\r\n";
}

// protected:

void queue::push(id_type& result, const string& item, bool sync)
{
   string key = key_type::encode(key_type::KT_QUEUE, queue_head_);

   // items that end in 0 are escaped to (0, 0), so we can distinguish them from headers (which end in (1, 0))
   if (item[item.size() - 1] == '\0')
      engine_->put(key, item + '\0', sync);
   else
      engine_->put(key, item, sync);

   result = queue_head_++;

   wake_up(); // in case there's a waiter waiting for this new item
}

void queue::push(id_type& result, const header_type& header, bool sync)
{
   string key = key_type::encode(key_type::KT_QUEUE, queue_head_);
   string buf;
   header.str(buf);

   engine_->put(key, buf, sync);

   result = queue_head_++;

   wake_up(); // in case there's a waiter waiting for this new item
}

void queue::push(id_type& result, const string& item, bool sync,
                 unsigned int priority, uint32_t delay_ms, timing_wheel* tw)
{
   if (delay_ms > 0 && tw)
   {
      // delayed message: store with KT_DELAY key and schedule in timing wheel
      id_type delay_id = delay_head_++;
      string key = key_type::encode(key_type::KT_DELAY, delay_id);

      // value format: [1B priority][8B original data size][data]
      string value;
      value.push_back(static_cast<char>(priority & 0x07));
      value.append(item);
      engine_->put(key, value, sync);

      tw->schedule(path_, delay_id, priority, delay_ms);
      result = delay_id;
      return;
   }

   if (priority > 0)
   {
      // priority message: enqueue in priority queue
      result = pq_.enqueue(*engine_, priority, item, sync);
      wake_up();
      return;
   }

   // normal FIFO message
   push(result, item, sync);
}

void queue::on_delay_expired(id_type delay_id)
{
   string key = key_type::encode(key_type::KT_DELAY, delay_id);
   string value;
   if (!engine_->get(key, value))
      return; // already consumed or missing

   // extract priority and original data
   unsigned int priority = static_cast<unsigned char>(value[0]) & 0x07;
   string item = value.substr(1);

   // remove delay key
   engine_->remove(key);

   // enqueue into the appropriate queue
   if (priority > 0)
   {
      id_type result;
      pq_.enqueue(*engine_, priority, item);
      (void)result;
   }
   else
   {
      id_type result;
      push(result, item, false);
   }

   wake_up();
}

bool queue::pop_begin(id_type& result)
{
   // first check returned items (previously opened but not erased)
   if (!returned_.empty())
   {
      result = *returned_.begin();
      returned_.erase(returned_.begin());
      ++items_open_;
      return true;
   }

   // then check priority queue (highest priority first)
   string pq_value;
   unsigned int pq_priority;
   id_type pq_id;
   if (pq_.dequeue(*engine_, pq_value, pq_priority, pq_id))
   {
      // store the priority message in the regular queue space temporarily
      // so pop_read can find it using the normal key schema
      result = queue_head_;
      string key = key_type::encode(key_type::KT_QUEUE, queue_head_);
      engine_->put(key, pq_value);
      queue_head_++;
      ++items_open_;
      return true;
   }

   // then check regular FIFO
   if (queue_tail_ != queue_head_)
   {
      result = queue_tail_++;
      ++items_open_;
      return true;
   }

   return false;
}

void queue::pop_read(string& result_item, header_type& result_header, id_type id)
{
   string key = key_type::encode(key_type::KT_QUEUE, id);
   engine_->get(key, result_item);

   result_header = header_type();

   // check the escapes
   if (result_item.size() > 2 && result_item[result_item.size() - 1] == '\0')
   {
      if (result_item[result_item.size() - 2] == '\1') // \1 \0 means header
         result_header = header_type(result_item);
      else if (result_item[result_item.size() - 2] == '\0') // \0 \0 means escaped \0
         result_item.resize(result_item.size() - 1);
      else
         throw system::system_error(system::errc::io_error,
            asio::error::get_system_category()); // anything else is bad data
   }
}

void queue::pop_end(bool erase, id_type id, const header_type& header)
{
   if (erase)
   {
      unique_ptr<write_batch> batch = engine_->new_write_batch();
      batch->remove(key_type::encode(key_type::KT_QUEUE, id));

      if (header.end > 1) // multi-chunk?
      {
         for (id_type k = header.beg; k != header.end; ++k)
            batch->remove(key_type::encode(key_type::KT_CHUNK, k));
      }

      engine_->apply_write_batch(*batch);

      bytes_evicted_ += header.size;

      // the storage engine is conservative about reclaiming deleted keys from its underlying journal.
      // let's amortize this reclamation cost by compacting the evicted range when it reaches 32MB in size.
      if (bytes_evicted_ > 33554432)
      {
         compact();
         bytes_evicted_ = 0;
      }
   }
   else
   {
      returned_.insert(id);

      wake_up(); // in case there's a waiter waiting for this returned key
   }

   --items_open_;
}

void queue::reserve_chunks(header_type& result, size_type count)
{
   result = header_type(chunks_head_, chunks_head_ + count, 0);
   chunks_head_ += count;
}

void queue::write_chunk(const string& chunk, id_type chunk_key)
{
   engine_->put(key_type::encode(key_type::KT_CHUNK, chunk_key), chunk);
}

void queue::read_chunk(string& result, id_type chunk_key)
{
   engine_->get(key_type::encode(key_type::KT_CHUNK, chunk_key), result);
}

void queue::erase_chunks(const header_type& header)
{
   unique_ptr<write_batch> batch = engine_->new_write_batch();

   for (id_type k = header.beg; k != header.end; ++k)
      batch->remove(key_type::encode(key_type::KT_CHUNK, k));

   engine_->apply_write_batch(*batch);
}

// private:

void queue::wake_up()
{
   if (wake_up_it_ != waiters_.end())
   {
      wake_up_it_->timer.cancel();
      ++wake_up_it_;
   }
}

void queue::waiter_wakeup(const system::error_code& e, ptr_list<queue::waiter>::iterator waiter_it)
{
   if (waiter_it == wake_up_it_) // did we time out on the next waiter in line?  too bad.
      ++wake_up_it_;

   ptr_list<waiter>::auto_type waiter = waiters_.release(waiter_it);

   if (!returned_.empty() || queue_tail_ < queue_head_ || pq_.count() > 0)
      waiter->cb(system::error_code());
   else
      waiter->cb(asio::error::timed_out);
}

void queue::compact()
{
   unique_ptr<storage_iterator> it = engine_->new_iterator();

   // compact queue range first
   string kq_beg = key_type::encode(key_type::KT_QUEUE, 0);
   it->seek(kq_beg);
   if (!it->valid())
      return;

   string kq_end_key = it->key();
   pair<char, id_type> kq_end_decoded = key_type::decode(kq_end_key);
   if (kq_end_decoded.second > 0)
   {
      string kq_end = key_type::encode(key_type::KT_QUEUE, kq_end_decoded.second - 1);
      engine_->compact_range(kq_beg, kq_end);
   }

   // now compact chunk range
   string kc_beg = key_type::encode(key_type::KT_CHUNK, 0);
   it->seek(kc_beg);
   if (!it->valid())
      return log::INFO("queue<%1%>: compacted queue range to %2%", path_, kq_end_decoded.second);

   string kc_end_key = it->key();
   pair<char, id_type> kc_end_decoded = key_type::decode(kc_end_key);
   if (kc_end_decoded.second > 0)
   {
      string kc_end = key_type::encode(key_type::KT_CHUNK, kc_end_decoded.second - 1);
      engine_->compact_range(kc_beg, kc_end);
   }
   log::INFO("queue<%1%>: compacted queue range to %2%, chunk range to %3%", path_, kq_end_decoded.second, kc_end_decoded.second);
}

// child classes
void queue::header_type::str(string& out) const
{
   out = string(reinterpret_cast<const char *>(this), sizeof(header_type)) + '\1' + '\0';
}

} // darner
