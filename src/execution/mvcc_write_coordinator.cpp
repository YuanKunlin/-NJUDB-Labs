#include "mvcc_write_coordinator.h"

#include <vector>

#include "../../common/error.h"
#include "concurrency/mvcc_write_context.h"

namespace njudb {

namespace {

void ValidateInputs(Transaction *txn, VersionManager *version_manager)
{
  NJUDB_ASSERT(txn != nullptr, "MVCC write requires a transaction");
  NJUDB_ASSERT(version_manager != nullptr, "MVCC write requires a VersionManager");
  if (txn->GetProtocol() != ConcurrencyProtocol::MVCC) {
    NJUDB_THROW(NJUDB_UNSUPPORTED_OP, "MVCC write coordinator requires an MVCC transaction");
  }
}

void RestoreBookkeeping(Transaction *txn, size_t write_set_size, size_t index_write_set_size)
{
  txn->TruncateWriteSet(write_set_size);
  txn->TruncateIndexWriteSet(index_write_set_size);
}

}  // namespace

auto MVCCWriteCoordinator::Insert(
    TableHandle *table, const std::list<IndexHandle *> &indexes, Record &record,
    Transaction *txn, VersionManager *version_manager) -> RID
{
  ValidateInputs(txn, version_manager);
  const size_t write_set_size      = txn->GetWriteSet().size();
  const size_t index_write_set_size = txn->GetIndexWriteSet().size();

  RID                rid = INVALID_RID;
  VersionPreparation preparation;
  std::vector<IndexHandle *> inserted_indexes;
  try {
    MVCCWriteContext::Scope write_scope(txn);

    // 版本占位必须早于记录对其他事务可见：在页面真正写入前登记 undo 版本
    rid = table->InsertRecordBeforePageWrite(record, txn, [&](const RID &allocated_rid) {
      record.SetRID(allocated_rid);
      preparation = version_manager->PrepareVersion(
          txn, table->GetTableId(), allocated_rid, nullptr, false);
    });

    for (auto *index : indexes) {
      index->InsertRecord(record);
      txn->AppendIndexWriteRecord(
          IndexWriteRecord(IndexWriteType::INSERT, index->GetIndexId(), nullptr, record.Clone()));
      inserted_indexes.push_back(index);
    }
    return rid;
  } catch (...) {
    // 逆序撤销：索引项 -> 版本占位 -> 数据页 -> 簿记
    for (auto it = inserted_indexes.rbegin(); it != inserted_indexes.rend(); ++it) {
      try {
        (*it)->DeleteRecord(record);
      } catch (const NJUDBException_ &) {
      }
    }
    if (preparation.undo_record != nullptr) {
      try {
        version_manager->RollbackPreparedVersion(txn, preparation);
      } catch (const NJUDBException_ &) {
      }
    }
    if (rid != INVALID_RID) {
      try {
        table->DeleteRecord(rid, nullptr);
      } catch (const NJUDBException_ &) {
      }
    }
    RestoreBookkeeping(txn, write_set_size, index_write_set_size);
    throw;
  }
}

void MVCCWriteCoordinator::Update(
    TableHandle *table, const std::list<IndexHandle *> &indexes, const Record &old_record,
    const Record &new_record, Transaction *txn, VersionManager *version_manager)
{
  ValidateInputs(txn, version_manager);
  const size_t write_set_size       = txn->GetWriteSet().size();
  const size_t index_write_set_size = txn->GetIndexWriteSet().size();
  const RID    rid                  = old_record.GetRID();

  // 先做版本准备：写写冲突在触碰页面和索引之前就抛出
  VersionPreparation         preparation = version_manager->PrepareVersion(
      txn, table->GetTableId(), rid, old_record.Clone(), false);
  std::vector<IndexHandle *> updated_indexes;
  try {
    MVCCWriteContext::Scope write_scope(txn);
    table->UpdateRecord(rid, new_record, txn);

    for (auto *index : indexes) {
      index->UpdateRecord(old_record, new_record);
      txn->AppendIndexWriteRecord(IndexWriteRecord(
          IndexWriteType::UPDATE, index->GetIndexId(), old_record.Clone(), new_record.Clone()));
      updated_indexes.push_back(index);
    }
  } catch (...) {
    // 逆序撤销：已更新的索引项 -> 数据页 -> 版本准备 -> 簿记
    for (auto it = updated_indexes.rbegin(); it != updated_indexes.rend(); ++it) {
      try {
        (*it)->UpdateRecord(new_record, old_record);
      } catch (const NJUDBException_ &) {
      }
    }
    try {
      table->UpdateRecord(rid, old_record, nullptr);
    } catch (const NJUDBException_ &) {
    }
    try {
      version_manager->RollbackPreparedVersion(txn, preparation);
    } catch (const NJUDBException_ &) {
    }
    RestoreBookkeeping(txn, write_set_size, index_write_set_size);
    throw;
  }
}

void MVCCWriteCoordinator::Delete(
    TableHandle *table, const std::list<IndexHandle *> &indexes, const Record &old_record,
    Transaction *txn, VersionManager *version_manager)
{
  ValidateInputs(txn, version_manager);
  const size_t write_set_size       = txn->GetWriteSet().size();
  const size_t index_write_set_size = txn->GetIndexWriteSet().size();
  const RID    rid                  = old_record.GetRID();

  // 逻辑删除：只建立删除版本，页面/索引保持原样，等 GC 在安全水位后物理回收
  VersionPreparation preparation = version_manager->PrepareVersion(
      txn, table->GetTableId(), rid, old_record.Clone(), true);
  bool registered = false;
  try {
    version_manager->RegisterPendingDelete(table, indexes, old_record, preparation.undo_record);
    registered = true;
    // 记录回滚所需的旧元组，供 abort 恢复（逻辑删除本身不改页面）
    txn->AppendWriteRecord(TableWriteRecord(table->GetTableId(), rid, old_record.Clone(), INVALID_LSN));
  } catch (...) {
    if (registered) {
      version_manager->CancelPendingDelete(table, rid, preparation.undo_record);
    }
    try {
      version_manager->RollbackPreparedVersion(txn, preparation);
    } catch (const NJUDBException_ &) {
    }
    RestoreBookkeeping(txn, write_set_size, index_write_set_size);
    throw;
  }
}

}  // namespace njudb
