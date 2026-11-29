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
// Lab06 Phase 4: ARIES Recovery Implementation
//

#include "recovery.h"
#include "checkpoint_manager.h"
#include "concurrency/txn_manager.h"
#include "system/handle/table_handle.h"
#include <algorithm>
#include <csignal>
#include <cstring>
#include <cstdlib>
#include <fmt/format.h>
#include <filesystem>
#include <iostream>
#include <queue>
#include <unordered_set>

namespace njudb {

namespace {

constexpr const char *RECOVERY_CRASHPOINT_ENV = "NJUDB_TEST_RECOVERY_CRASHPOINT";

void MaybeCrashDuringRecovery(const char *point)
{
  const char *target = std::getenv(RECOVERY_CRASHPOINT_ENV);
  if (target != nullptr && std::string(target) == point) {
    std::raise(SIGKILL);
  }
}

auto CompensationOperation(DataOperationType operation) -> DataOperationType {
  switch (operation) {
    case DataOperationType::INSERT:
      return DataOperationType::DELETE;
    case DataOperationType::DELETE:
      return DataOperationType::INSERT;
    case DataOperationType::UPDATE:
      return DataOperationType::UPDATE;
    default:
      NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Cannot compensate invalid data operation");
  }
}

}  // namespace

void Recovery::SetDBHandle(DatabaseHandle *db_hdl) {
  db_hdls_.clear();
  if (db_hdl != nullptr) {
    db_hdls_[db_hdl->GetName()] = db_hdl;
  }
}

void Recovery::SetDBHandles(
    const std::unordered_map<std::string, std::unique_ptr<DatabaseHandle>> &db_hdls) {
  db_hdls_.clear();
  for (const auto &[name, db_hdl] : db_hdls) {
    db_hdls_[name] = db_hdl.get();
  }
}

auto Recovery::ResolveTable(const LogRecord &log_record) -> TableHandle * {
  const auto file_path = std::filesystem::path(log_record.GetFileName()).lexically_normal();
  const auto parent = file_path.parent_path();
  const auto table_name = file_path.stem().string();

  for (const auto &[name, db_hdl] : db_hdls_) {
    const auto db_path = std::filesystem::path(name).lexically_normal();
    if (db_path == parent || db_path.filename() == parent.filename()) {
      auto *table = db_hdl->GetTable(table_name);
      NJUDB_ASSERT(table != nullptr, fmt::format("Table '{}' must exist in database '{}'", table_name, name));
      return table;
    }
  }

  if (log_record.GetFileName().empty() && db_hdls_.size() == 1) {
    auto *table = db_hdls_.begin()->second->GetTable(table_name);
    NJUDB_ASSERT(table != nullptr, fmt::format("Table '{}' must exist during recovery", table_name));
    return table;
  }
  NJUDB_THROW(NJUDB_TABLE_MISS, fmt::format("Cannot route recovery log for '{}'", log_record.GetFileName()));
}

void Recovery::Recover()
{
  AnalyzeLog();
  Redo();
  MaybeCrashDuringRecovery("after_redo");
  Undo();
  MaybeCrashDuringRecovery("after_undo");

  // 恢复后的页面尽量刷出，避免再次崩溃时重复 redo（刷页内部会按页 LSN 先刷日志）
  for (auto &[name, db_handle] : db_hdls_) {
    if (db_handle == nullptr) {
      continue;
    }
    for (auto &[table_id, table] : db_handle->GetAllTables()) {
      buffer_pool_manager_->FlushAllPages(table_id);
    }
  }
}

void Recovery::AnalyzeLog()
{
  att_.clear();
  dpt_.clear();
  redo_start_lsn_ = 0;

  // 先把缓冲区里的日志刷出来，分析必须基于持久日志
  log_manager_->FlushLog();

  auto records = log_manager_->GetLogRecordsFrom(0);
  const lsn_t checkpoint_lsn = FindLastCheckpoint();

  size_t start_index = 0;
  if (checkpoint_lsn != INVALID_LSN) {
    while (start_index < records.size() && records[start_index].GetLSN() != checkpoint_lsn) {
      ++start_index;
    }
    if (start_index >= records.size()) {
      start_index = 0;
    }
    // 用 CHECKPOINT_END 的载荷做基线，然后从 BEGIN 开始重放期间的普通日志
    for (size_t i = start_index; i < records.size(); ++i) {
      if (records[i].GetLogRecordType() != LogRecordType::CHECKPOINT_END) {
        continue;
      }
      try {
        const auto &payload = records[i].GetCheckpointData();
        auto        checkpoint = Checkpoint::DeserializeFrom(payload.data(), payload.size());
        if (checkpoint.checkpoint_lsn_ != checkpoint_lsn) {
          continue;
        }
        for (const auto &entry : checkpoint.active_txns_) {
          ActiveTxnEntry active(entry.txn_id_, entry.last_lsn_, entry.protocol_, entry.state_);
          att_.insert_or_assign(entry.txn_id_, active);
        }
        for (const auto &[key, rec_lsn] : checkpoint.dirty_pages_) {
          dpt_[key] = rec_lsn;
        }
        break;
      } catch (const std::exception &) {
        // 不完整的检查点 END 不能作为恢复起点
      }
    }
  }

  for (size_t i = start_index; i < records.size(); ++i) {
    const auto &record = records[i];
    const lsn_t lsn     = record.GetLSN();
    const txn_id_t txn_id = record.GetTxnId();

    switch (record.GetLogRecordType()) {
      case LogRecordType::BEGIN: {
        ActiveTxnEntry entry(txn_id, lsn, record.GetProtocol(), TxnState::GROWING);
        att_.insert_or_assign(txn_id, entry);
        break;
      }
      case LogRecordType::COMMIT:
      case LogRecordType::ABORT:
        att_.erase(txn_id);
        break;
      case LogRecordType::UPDATE: {
        auto it = att_.find(txn_id);
        if (it == att_.end()) {
          ActiveTxnEntry entry(txn_id, lsn, record.GetProtocol(), TxnState::GROWING);
          it = att_.emplace(txn_id, entry).first;
        }
        it->second.last_lsn_ = lsn;
        const auto key = std::make_pair(record.GetFileName(), record.GetPageId());
        auto       page_it = dpt_.find(key);
        if (page_it == dpt_.end()) {
          dpt_[key] = lsn;
        } else if (lsn < page_it->second) {
          page_it->second = lsn;
        }
        break;
      }
      case LogRecordType::CLR: {
        auto it = att_.find(txn_id);
        if (it != att_.end()) {
          it->second.last_lsn_       = lsn;
          it->second.undo_next_lsn_  = record.GetUndoNextLSN();
        }
        const auto key = std::make_pair(record.GetFileName(), record.GetPageId());
        auto       page_it = dpt_.find(key);
        if (page_it == dpt_.end()) {
          dpt_[key] = lsn;
        } else if (lsn < page_it->second) {
          page_it->second = lsn;
        }
        break;
      }
      default:
        break;
    }
  }

  if (!dpt_.empty()) {
    redo_start_lsn_ = dpt_.begin()->second;
    for (const auto &[key, rec_lsn] : dpt_) {
      redo_start_lsn_ = std::min(redo_start_lsn_, rec_lsn);
    }
  } else {
    redo_start_lsn_ = 0;
  }
}

void Recovery::Redo()
{
  if (db_hdls_.empty()) {
    // 没有真实数据库文件（例如只做日志分析的测试），没有页面需要重放
    return;
  }

  for (const auto &record : log_manager_->GetLogRecordsFrom(redo_start_lsn_)) {
    const auto type = record.GetLogRecordType();
    if (type != LogRecordType::UPDATE && type != LogRecordType::CLR) {
      continue;
    }
    // 只重放 DPT 中记录的页面，且不能早于页面的 recLSN
    const auto key = std::make_pair(record.GetFileName(), record.GetPageId());
    if (!dpt_.empty()) {
      auto it = dpt_.find(key);
      if (it == dpt_.end() || record.GetLSN() < it->second) {
        continue;
      }
    }
    ApplyLogRecord(record);
  }
}

void Recovery::Undo()
{
  log_manager_->FlushLog();
  if (att_.empty()) {
    return;
  }

  // 全局按 LSN 降序处理 loser，而不是按事务分组，
  // 保证同一记录上的后写先撤销
  using UndoItem = std::pair<lsn_t, txn_id_t>;
  std::priority_queue<UndoItem> undo_queue;
  for (const auto &[txn_id, entry] : att_) {
    const lsn_t start = entry.undo_next_lsn_ != INVALID_LSN ? entry.undo_next_lsn_ : entry.last_lsn_;
    if (start != INVALID_LSN) {
      undo_queue.emplace(start, txn_id);
    }
  }

  auto finish_transaction = [this](txn_id_t txn_id) {
    auto entry_it = att_.find(txn_id);
    const lsn_t prev_lsn =
        entry_it != att_.end() && entry_it->second.last_lsn_ != INVALID_LSN
            ? entry_it->second.last_lsn_
            : INVALID_LSN;
    LogRecord abort_record(txn_id, prev_lsn, LogRecordType::ABORT);
    log_manager_->AppendLogRecord(abort_record);
    att_.erase(txn_id);
  };

  while (!undo_queue.empty()) {
    auto [lsn, txn_id] = undo_queue.top();
    undo_queue.pop();
    if (att_.find(txn_id) == att_.end()) {
      continue;
    }
    const LogRecord record = log_manager_->ReadLogRecord(lsn);
    switch (record.GetLogRecordType()) {
      case LogRecordType::UPDATE: {
        const lsn_t next = record.GetPrevLSN();
        UndoLogRecord(record, txn_id);
        MaybeCrashDuringRecovery("after_undo_record");
        if (next != INVALID_LSN) {
          undo_queue.emplace(next, txn_id);
        } else {
          finish_transaction(txn_id);
        }
        break;
      }
      case LogRecordType::CLR: {
        const lsn_t next = record.GetUndoNextLSN();
        if (next != INVALID_LSN) {
          undo_queue.emplace(next, txn_id);
        } else {
          finish_transaction(txn_id);
        }
        break;
      }
      case LogRecordType::BEGIN:
      default:
        // 事务链走到 BEGIN：没有更多要撤销的记录
        finish_transaction(txn_id);
        break;
    }
  }

  log_manager_->FlushLog();
}

auto Recovery::FindLastCheckpoint() -> lsn_t
{
  lsn_t last_checkpoint = INVALID_LSN;
  lsn_t pending_begin   = INVALID_LSN;

  for (const auto &record : log_manager_->GetLogRecordsFrom(0)) {
    if (record.GetLogRecordType() == LogRecordType::CHECKPOINT_BEGIN) {
      pending_begin = record.GetLSN();
      continue;
    }
    if (record.GetLogRecordType() != LogRecordType::CHECKPOINT_END) {
      continue;
    }
    if (pending_begin == INVALID_LSN) {
      continue;
    }
    try {
      const auto &payload = record.GetCheckpointData();
      auto        checkpoint = Checkpoint::DeserializeFrom(payload.data(), payload.size());
      if (checkpoint.checkpoint_lsn_ == pending_begin) {
        last_checkpoint = pending_begin;
      }
    } catch (const std::exception &) {
      // END 载荷损坏：忽略这一对，继续找更早的完整检查点
    }
    pending_begin = INVALID_LSN;
  }
  return last_checkpoint;
}

void Recovery::ApplyLogRecord(const LogRecord &log_record)
{
  auto *table = ResolveTable(log_record);
  if (table == nullptr) {
    return;
  }

  const DataOperationType operation = log_record.GetOperationType();
  std::vector<char>       image;
  bool                    force_delete = false;

  if (log_record.GetLogRecordType() == LogRecordType::UPDATE) {
    // 重放 after-image；DELETE 没有 image
    if (operation == DataOperationType::INSERT || operation == DataOperationType::UPDATE) {
      image = log_record.GetNewData();
    }
    // MVCC 的逻辑删除不改页面 LSN，重放时必须强制物理化删除，
    // 否则页面 LSN 比日志新会导致“已删除”的行在恢复后仍然可见
    force_delete = (log_record.GetProtocol() == ConcurrencyProtocol::MVCC &&
                    operation == DataOperationType::DELETE);
  } else {
    // CLR 的 redo 数据存在 new_data_
    image = log_record.GetNewData();
  }

  table->ApplyRecoveryOperation(log_record.GetPageId(), log_record.GetOffset(), operation, image,
      log_record.GetLSN(), force_delete);
}

auto Recovery::UndoLogRecord(const LogRecord &log_record, txn_id_t txn_id) -> lsn_t
{
  const DataOperationType compensation = CompensationOperation(log_record.GetOperationType());
  const lsn_t             undo_next    = log_record.GetPrevLSN();

  // 撤销读 before-image：撤销 INSERT 是 DELETE（无 image），
  // 撤销 DELETE 是 INSERT（用旧元组），撤销 UPDATE 是 UPDATE（用旧元组）
  std::vector<char> image;
  if (compensation == DataOperationType::INSERT || compensation == DataOperationType::UPDATE) {
    image = log_record.GetOldData();
  }

  lsn_t prev_lsn = log_record.GetLSN();
  auto  entry_it = att_.find(txn_id);
  if (entry_it != att_.end() && entry_it->second.last_lsn_ != INVALID_LSN) {
    prev_lsn = entry_it->second.last_lsn_;
  }

  const file_id_t current_file_id =
      log_record.GetFileName().empty() ? log_record.GetFileId()
                                       : log_record.ResolveFileId(disk_manager_);

  LogRecord clr_record(txn_id, prev_lsn, LogRecordType::CLR, undo_next, current_file_id,
      log_record.GetPageId(), log_record.GetOffset(), static_cast<uint32_t>(image.size()),
      image.empty() ? nullptr : image.data(), compensation, disk_manager_);
  const lsn_t clr_lsn = log_manager_->AppendLogRecord(clr_record);

  if (!db_hdls_.empty()) {
    try {
      auto *table = ResolveTable(log_record);
      if (table != nullptr) {
        table->ApplyRecoveryOperation(log_record.GetPageId(), log_record.GetOffset(),
            compensation, image, clr_lsn, false);
      }
    } catch (const std::exception &) {
      // 没有对应数据库句柄的记录无法物理撤销，但仍保留 CLR 供再次恢复跳过
    }
  }

  if (entry_it != att_.end()) {
    entry_it->second.last_lsn_      = clr_lsn;
    entry_it->second.undo_next_lsn_ = undo_next;
  }
  return clr_lsn;
}

}  // namespace njudb
