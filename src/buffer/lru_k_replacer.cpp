//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// lru_k_replacer.cpp
//
// Identification: src/buffer/lru_k_replacer.cpp
//
<<<<<<< HEAD
// Copyright (c) 2015-2022, Carnegie Mellon University Database Group
=======
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
>>>>>>> fdfc055fec5125da2c9900c7b73cbaf2a082bb75
//
//===----------------------------------------------------------------------===//

#include "buffer/lru_k_replacer.h"
<<<<<<< HEAD
#include <cstddef>
#include <exception>
#include <iterator>
#include <limits>
#include <mutex>
#include "common/config.h"
=======
>>>>>>> fdfc055fec5125da2c9900c7b73cbaf2a082bb75
#include "common/exception.h"

namespace bustub {

<<<<<<< HEAD
LRUKReplacer::LRUKReplacer(size_t num_frames, size_t k) : replacer_size_(num_frames), k_(k) {}

auto LRUKReplacer::Evict() -> std::optional<frame_id_t> {
  std::lock_guard<std::mutex> lock(latch_);
  size_t tmp_min;
  int index_min = -1;
  size_t i = 0;
  bool flag = false;
  // 1、在visited_cnt>=k_的情况下，淘汰timestamp最早的那个
  // 2、有visited_cnt<k的情况下，优先淘汰
  // 3、有多个+inf时，优先淘汰timestamp最早的那个
  if (!level1_.empty()) {
    for (const auto &elem : level1_) {
      if (!flag && node_store_[elem].is_evictable_) {
        tmp_min = elem;
        index_min = i;
        flag = true;
      }

      if (node_store_[elem].history_.back() < node_store_[tmp_min].history_.back() && node_store_[elem].is_evictable_) {
        tmp_min = elem;
        index_min = i;
      }
      ++i;
    }
    if (index_min != -1) {
      auto it1 = level1_.begin();
      std::advance(it1, index_min);
      level1_.erase(it1);
      curr_size_--;
      node_store_.erase(tmp_min);
      std::cout << "被逐出的Frame: " << tmp_min << std::endl;
      return tmp_min;
    }
  }
  if (!level2_.empty()) {
    i = 0;  // 重置i
    for (const auto &elem : level2_) {
      if (!flag && node_store_[elem].is_evictable_) {
        tmp_min = elem;
        index_min = i;
        flag = true;
        std::cout << "tmp_min" << tmp_min << "的最远访问时间是: "
                  << " " << node_store_[tmp_min].history_.back() << std::endl;
      }
      std::cout << "当前elem" << elem << "的最远访问时间是: "
                << " " << node_store_[elem].history_.back() << std::endl;
      if (node_store_[elem].history_.back() < node_store_[tmp_min].history_.back() && node_store_[elem].is_evictable_) {
        tmp_min = elem;
        index_min = i;
      }
      ++i;
    }
    if (index_min != -1) {
      auto it2 = level2_.begin();
      std::advance(it2, index_min);
      level2_.erase(it2);
      curr_size_--;
      node_store_.erase(tmp_min);
      std::cout << "被逐出的Frame: " << tmp_min << std::endl;
      return tmp_min;
    }
  }
  return std::nullopt;
}

void LRUKReplacer::RecordAccess(frame_id_t frame_id, [[maybe_unused]] AccessType access_type) {
  std::lock_guard<std::mutex> lock(latch_);
  auto it = node_store_.find(frame_id);
  if (it == node_store_.end()) {
    level1_.push_back(frame_id);
    node_store_[frame_id].fid_ = frame_id;
    node_store_[frame_id].level_ = 1;
  }

  if (node_store_[frame_id].history_.size() == k_) {  // 如果这个frame的history大小达到临界值了
    node_store_[frame_id].history_.pop_back();
  }

  current_timestamp_++;
  node_store_[frame_id].history_.push_front(current_timestamp_);

  node_store_[frame_id].visited_cnt_++;

  if (node_store_[frame_id].visited_cnt_ == k_) {  // 访问次数第一次达到阈值放入level2
    for (auto it = level1_.begin(); it != level1_.end(); it++) {
      if (*it == frame_id) {
        level1_.erase(it);
        break;
      }
    }
    level2_.push_back(frame_id);
    node_store_[frame_id].level_ = 2;
  }
}

void LRUKReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {
  std::lock_guard<std::mutex> lock(latch_);
  auto it = node_store_.find(frame_id);
  if (it == node_store_.end()) {
    return;
  }
  if (!node_store_[frame_id].is_evictable_ && set_evictable) {
    curr_size_++;
  }
  if (node_store_[frame_id].is_evictable_ && !set_evictable) {
    curr_size_--;
  }
  node_store_[frame_id].is_evictable_ = set_evictable;
}

void LRUKReplacer::Remove(frame_id_t frame_id) {
  std::lock_guard<std::mutex> lock(latch_);

  auto it = node_store_.find(frame_id);
  if (it == node_store_.end()) {
    return;
  }

  if (!node_store_[frame_id].is_evictable_) {
    throw std::exception();
  }

  if (node_store_[frame_id].level_ == 1) {
    for (auto it = level1_.begin(); it != level1_.end(); it++) {
      if (*it == frame_id) {
        level1_.erase(it);
        break;
      }
    }
  } else {
    for (auto it = level2_.begin(); it != level2_.end(); it++) {
      if (*it == frame_id) {
        level2_.erase(it);
        break;
      }
    }
  }
  node_store_.erase(frame_id);
  curr_size_--;
}

auto LRUKReplacer::Size() -> size_t {
  std::lock_guard<std::mutex> lock(latch_);
  return curr_size_;
}

}  // namespace bustub
=======
/**
 *
 * TODO(P1): Add implementation
 *
 * @brief a new LRUKReplacer.
 * @param num_frames the maximum number of frames the LRUReplacer will be required to store
 */
LRUKReplacer::LRUKReplacer(size_t num_frames, size_t k) : replacer_size_(num_frames), k_(k) {}

/**
 * TODO(P1): Add implementation
 *
 * @brief Find the frame with largest backward k-distance and evict that frame. Only frames
 * that are marked as 'evictable' are candidates for eviction.
 *
 * A frame with less than k historical references is given +inf as its backward k-distance.
 * If multiple frames have inf backward k-distance, then evict frame whose oldest timestamp
 * is furthest in the past.
 *
 * Successful eviction of a frame should decrement the size of replacer and remove the frame's
 * access history.
 *
 * @return the frame ID if a frame is successfully evicted, or `std::nullopt` if no frames can be evicted.
 */
auto LRUKReplacer::Evict() -> std::optional<frame_id_t> { return std::nullopt; }

/**
 * TODO(P1): Add implementation
 *
 * @brief Record the event that the given frame id is accessed at current timestamp.
 * Create a new entry for access history if frame id has not been seen before.
 *
 * If frame id is invalid (ie. larger than replacer_size_), throw an exception. You can
 * also use BUSTUB_ASSERT to abort the process if frame id is invalid.
 *
 * @param frame_id id of frame that received a new access.
 * @param access_type type of access that was received. This parameter is only needed for
 * leaderboard tests.
 */
void LRUKReplacer::RecordAccess(frame_id_t frame_id, [[maybe_unused]] AccessType access_type) {}

/**
 * TODO(P1): Add implementation
 *
 * @brief Toggle whether a frame is evictable or non-evictable. This function also
 * controls replacer's size. Note that size is equal to number of evictable entries.
 *
 * If a frame was previously evictable and is to be set to non-evictable, then size should
 * decrement. If a frame was previously non-evictable and is to be set to evictable,
 * then size should increment.
 *
 * If frame id is invalid, throw an exception or abort the process.
 *
 * For other scenarios, this function should terminate without modifying anything.
 *
 * @param frame_id id of frame whose 'evictable' status will be modified
 * @param set_evictable whether the given frame is evictable or not
 */
void LRUKReplacer::SetEvictable(frame_id_t frame_id, bool set_evictable) {}

/**
 * TODO(P1): Add implementation
 *
 * @brief Remove an evictable frame from replacer, along with its access history.
 * This function should also decrement replacer's size if removal is successful.
 *
 * Note that this is different from evicting a frame, which always remove the frame
 * with largest backward k-distance. This function removes specified frame id,
 * no matter what its backward k-distance is.
 *
 * If Remove is called on a non-evictable frame, throw an exception or abort the
 * process.
 *
 * If specified frame is not found, directly return from this function.
 *
 * @param frame_id id of frame to be removed
 */
void LRUKReplacer::Remove(frame_id_t frame_id) {}

/**
 * TODO(P1): Add implementation
 *
 * @brief Return replacer's size, which tracks the number of evictable frames.
 *
 * @return size_t
 */
auto LRUKReplacer::Size() -> size_t { return 0; }

}  // namespace bustub
>>>>>>> fdfc055fec5125da2c9900c7b73cbaf2a082bb75
