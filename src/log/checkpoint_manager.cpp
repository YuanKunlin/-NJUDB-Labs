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
// Lab06 Phase 3: Checkpoint Manager Implementation
//

#include "checkpoint_manager.h"
#include "recovery.h"  // For FilePageHash
#include "concurrency/txn_manager.h"
#include "concurrency/version_manager.h"
#include "storage/buffer/buffer_pool_manager.h"
#include "../../../common/error.h"
#include <cstring>

namespace njudb {

void Checkpoint::SerializeTo(char *buffer) const {
  char *cursor = buffer;

  auto write_bytes = [&cursor](const void *data, size_t size) {
    if (size > 0) {
      std::memcpy(cursor, data, size);
      cursor += size;
    }
  };
  auto write_u32 = [&write_bytes](uint32_t value) { write_bytes(&value, sizeof(value)); };
  auto write_i32 = [&write_bytes](int32_t value) { write_bytes(&value, sizeof(value)); };

  write_i32(checkpoint_lsn_);

  // ATT：事务数 + 每个事务的 (txn_id, last_lsn, protocol, state)
  write_u32(static_cast<uint32_t>(active_txns_.size()));
  for (const auto &entry : active_txns_) {
    write_i32(entry.txn_id_);
    write_i32(entry.last_lsn_);
    const uint8_t protocol = static_cast<uint8_t>(entry.protocol_);
    const uint8_t state    = static_cast<uint8_t>(entry.state_);
    write_bytes(&protocol, sizeof(protocol));
    write_bytes(&state, sizeof(state));
  }

  // DPT：条目数 + 每个条目的 (文件名长度, 文件名, page_id, recLSN)
  write_u32(static_cast<uint32_t>(dirty_pages_.size()));
  for (const auto &[key, rec_lsn] : dirty_pages_) {
    write_u32(static_cast<uint32_t>(key.first.size()));
    write_bytes(key.first.data(), key.first.size());
    write_i32(key.second);
    write_i32(rec_lsn);
  }
}

auto Checkpoint::DeserializeFrom(const char *buffer, size_t buffer_size) -> Checkpoint {
  if (buffer == nullptr || buffer_size < sizeof(lsn_t) + 2 * sizeof(uint32_t)) {
    NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Checkpoint buffer is truncated");
  }

  const char *cursor = buffer;
  auto        read_bytes = [&cursor, &buffer, buffer_size](void *out, size_t size) {
    if (static_cast<size_t>(cursor - buffer) + size > buffer_size) {
      NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Checkpoint buffer is truncated");
    }
    std::memcpy(out, cursor, size);
    cursor += size;
  };
  auto read_u32 = [&read_bytes]() {
    uint32_t value = 0;
    read_bytes(&value, sizeof(value));
    return value;
  };
  auto read_i32 = [&read_bytes]() {
    int32_t value = 0;
    read_bytes(&value, sizeof(value));
    return value;
  };

  Checkpoint checkpoint;
  checkpoint.checkpoint_lsn_ = read_i32();

  const uint32_t att_count = read_u32();
  if (att_count > (buffer_size - sizeof(uint32_t)) / 10) {
    NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Invalid ATT entry count in checkpoint");
  }
  checkpoint.active_txns_.reserve(att_count);
  for (uint32_t i = 0; i < att_count; ++i) {
    Checkpoint::ATTEntry entry;
    entry.txn_id_   = read_i32();
    entry.last_lsn_ = read_i32();
    uint8_t protocol = 0;
    uint8_t state    = 0;
    read_bytes(&protocol, sizeof(protocol));
    read_bytes(&state, sizeof(state));
    if (protocol != static_cast<uint8_t>(ConcurrencyProtocol::TWO_PHASE_LOCKING) &&
        protocol != static_cast<uint8_t>(ConcurrencyProtocol::MVCC)) {
      NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Invalid protocol in checkpoint ATT");
    }
    if (state > static_cast<uint8_t>(TxnState::ABORTED)) {
      NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Invalid state in checkpoint ATT");
    }
    entry.protocol_ = static_cast<ConcurrencyProtocol>(protocol);
    entry.state_    = static_cast<TxnState>(state);
    checkpoint.active_txns_.push_back(entry);
  }

  const uint32_t dpt_count = read_u32();
  if (dpt_count > (buffer_size - sizeof(uint32_t)) / 12) {
    NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Invalid DPT entry count in checkpoint");
  }
  for (uint32_t i = 0; i < dpt_count; ++i) {
    const uint32_t name_size = read_u32();
    if (name_size > buffer_size) {
      NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Invalid filename size in checkpoint DPT");
    }
    std::string filename(name_size, '\0');
    read_bytes(filename.data(), name_size);
    const page_id_t page_id = read_i32();
    const lsn_t     rec_lsn = read_i32();
    checkpoint.dirty_pages_[std::make_pair(std::move(filename), page_id)] = rec_lsn;
  }

  if (static_cast<size_t>(cursor - buffer) != buffer_size) {
    NJUDB_THROW(NJUDB_LOG_DESERIALIZATION_ERROR, "Checkpoint has trailing bytes");
  }
  return checkpoint;
}

auto Checkpoint::GetSize() const -> size_t {
  // checkpoint_lsn(4) + att_count(4) + 每个 ATT 条目 10 字节
  // + dpt_count(4) + 每个 DPT 条目 (4 + 文件名长度 + 4 + 4)
  size_t size = sizeof(lsn_t) + sizeof(uint32_t);
  size += active_txns_.size() * (sizeof(txn_id_t) + sizeof(lsn_t) + 1 + 1);
  size += sizeof(uint32_t);
  for (const auto &[key, rec_lsn] : dirty_pages_) {
    size += sizeof(uint32_t) + key.first.size() + sizeof(page_id_t) + sizeof(lsn_t);
  }
  return size;
}

void CheckpointManager::CreateCheckpoint() {
  if (log_manager_ == nullptr) {
    return;
  }

  // 1. 先写 CHECKPOINT_BEGIN，检查点 LSN 就是它
  LogRecord begin_record(INVALID_TXN_ID, INVALID_LSN, LogRecordType::CHECKPOINT_BEGIN);
  const lsn_t checkpoint_lsn = log_manager_->AppendLogRecord(begin_record);

  // 2. 模糊检查点：收集此刻的 ATT/DPT，期间普通事务可以继续执行
  Checkpoint checkpoint;
  checkpoint.checkpoint_lsn_ = checkpoint_lsn;
  checkpoint.active_txns_    = CollectATT();
  checkpoint.dirty_pages_    = CollectDPT();

  // 3. 把摘要放进 CHECKPOINT_END
  std::vector<char> checkpoint_data(checkpoint.GetSize());
  checkpoint.SerializeTo(checkpoint_data.data());
  LogRecord end_record(INVALID_TXN_ID, checkpoint_lsn, LogRecordType::CHECKPOINT_END,
      checkpoint_data);
  log_manager_->AppendLogRecord(end_record);

  // 4. 先持久化日志，再把 master record 指向这个检查点
  log_manager_->FlushLog();
  log_manager_->UpdateCheckpointLSN(checkpoint_lsn);
  last_checkpoint_lsn_ = checkpoint_lsn;
}

auto CheckpointManager::CollectATT() -> std::vector<Checkpoint::ATTEntry> {
  std::vector<Checkpoint::ATTEntry> entries;
  if (txn_manager_ == nullptr) {
    return entries;
  }
  // 2PL 与 MVCC 事务都在活动表里，协议和状态随条目一起记下
  for (auto *txn : txn_manager_->GetActiveTransactions()) {
    if (txn == nullptr) {
      continue;
    }
    Checkpoint::ATTEntry entry;
    entry.txn_id_   = txn->GetTxnId();
    entry.last_lsn_ = txn->GetPrevLSN();
    entry.protocol_ = txn->GetProtocol();
    entry.state_    = txn->GetState();
    entries.push_back(entry);
  }
  return entries;
}

auto CheckpointManager::CollectDPT() -> std::unordered_map<std::pair<std::string, page_id_t>, lsn_t, FilePageHash> {
  std::unordered_map<std::pair<std::string, page_id_t>, lsn_t, FilePageHash> dirty_pages;
  if (buffer_pool_manager_ != nullptr) {
    dirty_pages = buffer_pool_manager_->GetDirtyPages();
  }

  // MVCC 逻辑删除的记录在页面刷盘后仍然可能留在磁盘上，
  // 但版本链只在内存里，因此检查点必须保留这些页面，等恢复后继续回收
  if (version_manager_ != nullptr) {
    auto pending_deletes = version_manager_->GetPendingDeleteDPT();
    for (const auto &[key, rec_lsn] : pending_deletes) {
      auto found = dirty_pages.find(key);
      if (found == dirty_pages.end()) {
        dirty_pages[key] = rec_lsn;
      } else if (rec_lsn != INVALID_LSN) {
        found->second = found->second == INVALID_LSN ? rec_lsn : std::min(found->second, rec_lsn);
      }
    }
  }
  return dirty_pages;
}

void CheckpointManager::StartPeriodicCheckpointing(uint32_t interval_seconds) {
  // Stop existing thread if running
  StopPeriodicCheckpointing();
  
  checkpoint_interval_seconds_ = interval_seconds;
  stop_flag_.store(false);
  
  // Start background thread for periodic checkpointing
  checkpoint_thread_ = std::thread([this]() {
    while (!stop_flag_.load()) {
      // Sleep for the interval duration, checking stop_flag periodically
      auto start_time = std::chrono::steady_clock::now();
      auto target_time = start_time + std::chrono::seconds(checkpoint_interval_seconds_);
      
      while (std::chrono::steady_clock::now() < target_time) {
        if (stop_flag_.load()) {
          return;  // Exit thread if stop requested
        }
        // Check every second to allow responsive shutdown
        std::this_thread::sleep_for(std::chrono::seconds(1));
      }
      
      // Create checkpoint if not stopped
      if (!stop_flag_.load()) {
        try {
          CreateCheckpoint();
        } catch (const std::exception &e) {
          // Log error but continue periodic checkpointing
          NJUDB_LOG_ERROR(fmt::format("Periodic checkpoint failed: {}", e.what()));
        }
      }
    }
  });
}

void CheckpointManager::StopPeriodicCheckpointing() {
  if (checkpoint_thread_.joinable()) {
    stop_flag_.store(true);
    checkpoint_thread_.join();
  }
}

}  // namespace njudb
