/*------------------------------------------------------------------------------
 - Copyright (c) 2024. Websoft research group, Nanjing University.
 -
 - This program is free software: you can redistribute it and/or modify
 - it under the terms of the GNU General Public License as published by
 - the Free Software Foundation, either version 3 of the License, or
 - (at your option) any later version.
 -
 - This program is distributed in the hope that it will be useful,
 - but WITHOUT ANY WARRANTY; without even the implied warranty of
 - MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 - GNU General Public License for more details.
 -
 - You should have received a copy of the GNU General Public License
 - along with this program.  If not, see <https://www.gnu.org/licenses/>.
 -----------------------------------------------------------------------------*/

//
// Created for Lab05 - Dual Protocol Architecture
//

#include "concurrency/timestamp_oracle.h"
#include "../../common/error.h"
#include <algorithm>

namespace njudb {

auto TimestampOracle::GetNextTimestamp() -> timestamp_t {
  // fetch_add 返回旧值：GetCurrentTimestamp 看到的下一个未被分配的值
  return next_timestamp_.fetch_add(1);
}

auto TimestampOracle::GetCurrentTimestamp() const -> timestamp_t {
  return next_timestamp_.load();
}

void TimestampOracle::RegisterTransaction(timestamp_t read_ts) {
  std::lock_guard<std::mutex> lock(latch_);
  active_transactions_.insert(read_ts);
}

void TimestampOracle::UnregisterTransaction(timestamp_t read_ts) {
  std::lock_guard<std::mutex> lock(latch_);
  active_transactions_.erase(read_ts);
}

auto TimestampOracle::GetWatermark() const -> timestamp_t {
  std::lock_guard<std::mutex> lock(latch_);
  if (active_transactions_.empty()) {
    return next_timestamp_.load();
  }
  auto it = std::min_element(active_transactions_.begin(), active_transactions_.end());
  return *it;
}

auto TimestampOracle::GetActiveTransactionCount() const -> size_t {
  std::lock_guard<std::mutex> lock(latch_);
  return active_transactions_.size();
}

}  // namespace njudb
