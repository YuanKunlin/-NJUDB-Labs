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
// Created for Lab05 Phase 4.1/4.2 - MVCC Version Management
//

#include "concurrency/version_manager.h"
#include "concurrency/transaction.h"
#include "system/handle/index_handle.h"
#include "system/handle/table_handle.h"

#include <algorithm>

namespace njudb {

//===--------------------------------------------------------------------===//
// VersionManager Implementation
//===--------------------------------------------------------------------===//

VersionManager::~VersionManager() {
  // Version table destructor will clean up all version chains
  // Nothing else to do here
}

auto VersionManager::CreateVersion(Transaction *txn, const RID &rid, RecordUptr old_tuple) -> UndoRecord* {
  return PrepareVersion(txn, rid, std::move(old_tuple), false).undo_record;
}

auto VersionManager::CreateDeleteVersion(Transaction *txn, const RID &rid, RecordUptr old_tuple) -> UndoRecord* {
  return PrepareVersion(txn, rid, std::move(old_tuple), true).undo_record;
}

auto VersionManager::PrepareVersion(
    Transaction *txn, const RID &rid, RecordUptr old_tuple, bool deleted) -> VersionPreparation {
  return PrepareVersion(txn, INVALID_TABLE_ID, rid, std::move(old_tuple), deleted);
}

auto VersionManager::PrepareVersion(
    Transaction *txn, table_id_t table_id, const RID &rid, RecordUptr old_tuple, bool deleted) -> VersionPreparation {
  const VersionKey        key{table_id, rid};
  VersionChainHandle      chain = version_table_.GetOrCreateVersionChain(key);
  VersionPreparation      preparation;
  preparation.chain = chain;

  // 同一事务重复写时复用未提交链头；其他事务持有未提交链头则冲突
  auto existing = chain->PrepareExistingWrite(txn->GetTxnId(), deleted);
  if (existing.conflict) {
    NJUDB_THROW(NJUDB_MVCC_WRITE_CONFLICT,
        fmt::format("Tuple {} is being written by another transaction", rid.ToString()));
  }
  if (existing.undo_record != nullptr) {
    preparation.undo_record      = existing.undo_record;
    preparation.created          = false;
    preparation.previous_deleted = existing.previous_deleted;
    return preparation;
  }

  auto *undo = new UndoRecord(txn->GetTxnId(), rid, std::move(old_tuple), txn->GetReadTimestamp());
  undo->SetDeleted(deleted);
  try {
    chain->InsertVersion(undo);
  } catch (...) {
    delete undo;
    throw;
  }
  txn->AddUndoRecord(undo);
  preparation.undo_record      = undo;
  preparation.created          = true;
  preparation.previous_deleted = false;
  return preparation;
}

void VersionManager::RollbackPreparedVersion(Transaction *txn, const VersionPreparation &preparation) {
  if (preparation.undo_record == nullptr) {
    return;
  }
  if (preparation.created) {
    if (preparation.chain != nullptr && preparation.chain->RemoveUncommittedHead(preparation.undo_record)) {
      txn->RemoveUndoRecord(preparation.undo_record);
      delete preparation.undo_record;
    }
    return;
  }
  if (preparation.chain != nullptr) {
    preparation.chain->RestoreExistingWrite(preparation.undo_record, preparation.previous_deleted);
  }
}

void VersionManager::RegisterPendingDelete(TableHandle *table, const std::list<IndexHandle *> &indexes,
    const Record &indexed_tuple, UndoRecord *delete_version) {
  if (table == nullptr || delete_version == nullptr) {
    return;
  }
  PendingDelete pending;
  pending.table          = table;
  pending.key            = VersionKey{table->GetTableId(), delete_version->GetRID()};
  pending.delete_version = delete_version;
  pending.chain          = version_table_.FindVersionChain(pending.key);
  pending.indexes.assign(indexes.begin(), indexes.end());
  pending.indexed_tuple = indexed_tuple.Clone();

  std::lock_guard<std::mutex> lock(pending_delete_latch_);
  pending_deletes_.push_back(std::move(pending));
}

void VersionManager::CancelPendingDelete(TableHandle *table, const RID &rid, UndoRecord *delete_version) {
  std::lock_guard<std::mutex> lock(pending_delete_latch_);
  const table_id_t            table_id = table != nullptr ? table->GetTableId() : INVALID_TABLE_ID;
  pending_deletes_.erase(std::remove_if(pending_deletes_.begin(), pending_deletes_.end(),
                            [table_id, &rid, delete_version](const PendingDelete &pending) {
                              return pending.delete_version == delete_version &&
                                     pending.key.table_id == table_id && pending.key.rid == rid;
                            }),
      pending_deletes_.end());
}

void VersionManager::CancelPendingDelete(UndoRecord *delete_version) {
  if (delete_version == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(pending_delete_latch_);
  pending_deletes_.erase(std::remove_if(pending_deletes_.begin(), pending_deletes_.end(),
                            [delete_version](const PendingDelete &pending) {
                              return pending.delete_version == delete_version;
                            }),
      pending_deletes_.end());
}

auto VersionManager::ResolveVisibility(
    const RID &rid, timestamp_t read_ts, txn_id_t reader_txn_id) -> VersionVisibilityResult {
  return ResolveVisibility(INVALID_TABLE_ID, rid, read_ts, reader_txn_id);
}

auto VersionManager::ResolveVisibility(
    table_id_t table_id, const RID &rid, timestamp_t read_ts, txn_id_t reader_txn_id) -> VersionVisibilityResult {
  auto chain = version_table_.FindVersionChain({table_id, rid});
  if (chain == nullptr) {
    VersionVisibilityResult result;
    result.state = VersionVisibilityState::READ_PAGE;
    return result;
  }
  return chain->ResolveVisibility(read_ts, reader_txn_id);
}

auto VersionManager::HasVersionChain(const RID &rid) const -> bool {
  return HasVersionChain(INVALID_TABLE_ID, rid);
}

auto VersionManager::HasVersionChain(table_id_t table_id, const RID &rid) const -> bool {
  return version_table_.HasVersionChain({table_id, rid});
}

auto VersionManager::GetVersionChain(const RID &rid) -> VersionChainHandle {
  return GetVersionChain(INVALID_TABLE_ID, rid);
}

auto VersionManager::GetVersionChain(table_id_t table_id, const RID &rid) -> VersionChainHandle {
  return version_table_.FindVersionChain({table_id, rid});
}

auto VersionManager::PruneVersions(timestamp_t watermark) -> size_t {
  size_t pruned = 0;
  for (const auto &key : version_table_.GetAllKeys()) {
    auto chain = version_table_.FindVersionChain(key);
    if (chain != nullptr) {
      pruned += chain->PruneVersions(watermark);
    }
  }
  return pruned;
}

auto VersionManager::ReclaimDeletedTuples(timestamp_t watermark) -> size_t {
  std::lock_guard<std::mutex> lock(pending_delete_latch_);
  size_t                     reclaimed = 0;
  for (auto it = pending_deletes_.begin(); it != pending_deletes_.end();) {
    PendingDelete &pending = *it;
    if (pending.chain == nullptr || pending.delete_version == nullptr ||
        !pending.chain->CanReclaimDelete(pending.delete_version, watermark)) {
      ++it;
      continue;
    }

    // 旧快照已经全部结束：物理删除表记录、索引项和版本链
    try {
      pending.table->DeleteRecord(pending.key.rid, nullptr);
    } catch (const NJUDBException_ &) {
      // 记录已经不在，继续清理索引与版本链
    }
    for (auto *index : pending.indexes) {
      try {
        index->DeleteRecord(*pending.indexed_tuple);
      } catch (const NJUDBException_ &) {
        // 索引项可能已被删除
      }
    }
    version_table_.RemoveVersionChain(pending.key);
    it = pending_deletes_.erase(it);
    ++reclaimed;
  }
  return reclaimed;
}

auto VersionManager::GetPendingDeleteDPT() const
    -> std::unordered_map<std::pair<std::string, page_id_t>, lsn_t, FilePageHash> {
  std::unordered_map<std::pair<std::string, page_id_t>, lsn_t, FilePageHash> dpt;
  std::lock_guard<std::mutex> lock(pending_delete_latch_);
  for (const auto &pending : pending_deletes_) {
    if (pending.table == nullptr || pending.delete_version == nullptr) {
      continue;
    }
    const auto lsn = pending.delete_version->GetRecoveryLSN();
    auto       key = std::make_pair(pending.table->GetTableName(), pending.key.rid.PageID());
    auto       found = dpt.find(key);
    if (found == dpt.end() || lsn < found->second) {
      dpt[key] = lsn;
    }
  }
  return dpt;
}

auto VersionManager::GetVersionChainCount() const -> size_t {
  auto stats = version_table_.GetStats();
  return stats.total_chains;
}

auto VersionManager::GetTotalVersionCount() const -> size_t {
  auto stats = version_table_.GetStats();
  return stats.total_versions;
}

auto VersionManager::GetOrCreateVersionChain(const RID &rid) -> VersionChainHandle {
  return version_table_.GetOrCreateVersionChain(rid);
}

}  // namespace njudb
