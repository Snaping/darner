#ifndef __DARNER_QUEUE_MAP_HPP__
#define __DARNER_QUEUE_MAP_HPP__

#include <string>
#include <map>
#include <memory>

#include <boost/asio.hpp>
#include <boost/make_shared.hpp>
#include <boost/filesystem/operations.hpp>
#include <boost/function.hpp>

#include "darner/queue/queue.h"
#include "darner/queue/timing_wheel.h"
#include "darner/storage/storage_factory.h"

namespace darner {

// maps a queue name to a queue instance, reloads queues
// also owns the shared timing wheel for delayed messages
class queue_map
{
private:

   typedef std::map<std::string, boost::shared_ptr<queue> > container_type;

public:

   typedef container_type::iterator iterator;
   typedef container_type::const_iterator const_iterator;

   queue_map(boost::asio::io_service& ios, const std::string& data_path,
             const std::string& storage_type = "rocksdb")
   : data_path_(data_path), ios_(ios), storage_type_(storage_type)
   {
      // create shared timing wheel
      tw_.reset(new timing_wheel(ios_,
         boost::bind(&queue_map::on_delay_expired, this, _1)));
      tw_->start();

      boost::filesystem::directory_iterator end_it;
      for (boost::filesystem::directory_iterator it(data_path_); it != end_it; ++it)
      {
         std::string queue_name =
            boost::filesystem::path(it->path().filename()).string(); // useless recast for boost backwards compat
         queues_[queue_name] = create_queue(queue_name);
      }
   }

   ~queue_map()
   {
      if (tw_)
         tw_->stop();
   }

   boost::shared_ptr<queue> operator[] (const std::string& queue_name)
   {
      iterator it = queues_.find(queue_name);

      if (it == queues_.end())
         it = queues_.insert(container_type::value_type(queue_name, create_queue(queue_name))).first;

      return it->second;
   }

   void erase(const std::string& queue_name, bool recreate = false)
   {
      iterator it = queues_.find(queue_name);

      if (it == queues_.end())
         return;

      it->second->destroy();

      queues_.erase(it);

      if (recreate)
         queues_[queue_name] = create_queue(queue_name);
   }

   iterator begin()             { return queues_.begin(); }
   iterator end()               { return queues_.end(); }
   const_iterator begin() const { return queues_.begin(); }
   const_iterator end() const   { return queues_.end(); }

   // get the shared timing wheel (for use by handler/oqstream)
   timing_wheel* get_timing_wheel() { return tw_.get(); }

private:

   boost::shared_ptr<queue> create_queue(const std::string& queue_name)
   {
      std::unique_ptr<storage_engine> engine = storage_factory::create(storage_type_);
      return boost::make_shared<queue>(
         boost::ref(ios_),
         (data_path_ / queue_name).string(),
         std::move(engine));
   }

   // timing wheel callback: route expired delayed messages to the right queue
   void on_delay_expired(const timed_message& msg)
   {
      iterator it = queues_.find(msg.queue_name);
      if (it != queues_.end())
         it->second->on_delay_expired(msg.message_id);
   }

   std::map<std::string, boost::shared_ptr<queue> > queues_;

   boost::filesystem::path data_path_;
   boost::asio::io_service& ios_;
   std::string storage_type_;
   std::unique_ptr<timing_wheel> tw_;
};

} // darner

#endif // __DARNER_QUEUE_MAP_HPP__
