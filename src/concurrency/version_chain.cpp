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
// Created for Lab05 Phase 4.1 - Version Chain Infrastructure
//

#include "concurrency/version_chain.h"
#include "../../common/error.h"

namespace njudb {

auto VersionChain::CanInsertVersion() const -> bool {
  std::shared_lock<std::shared_mutex> lock(latch_);
  // 链头是未提交写者时不能插入新版本（写写冲突）
  return head_ == nullptr || head_->GetCommitTimestamp() != MAX_TS;
}

void VersionChain::InsertVersion(UndoRecord *new_version) {
  std::unique_lock<std::shared_mutex> lock(latch_);
  // 在排他临界区内复查：链头不能是其他事务的未提交写者（TOCTOU 保护）
  if (head_ != nullptr && head_->GetCommitTimestamp() == MAX_TS &&
      head_->GetTxnId() != new_version->GetTxnId()) {
    NJUDB_THROW(NJUDB_MVCC_WRITE_CONFLICT,
        fmt::format("Version chain head is uncommitted by transaction {}", head_->GetTxnId()));
  }
  new_version->SetPrev(head_);
  head_ = new_version;
  ++version_count_;
}

auto VersionChain::RemoveUncommittedHead(UndoRecord *version) -> bool {
  std::unique_lock<std::shared_mutex> lock(latch_);
  if (version == nullptr || version != head_ || version->GetCommitTimestamp() != MAX_TS) {
    return false;
  }
  head_ = version->GetPrev();
  version->SetPrev(nullptr);
  --version_count_;
  return true;
}

auto VersionChain::PrepareExistingWrite(txn_id_t txn_id, bool deleted) -> ExistingVersionPreparation {
  std::unique_lock<std::shared_mutex> lock(latch_);
  ExistingVersionPreparation preparation;
  if (head_ == nullptr || head_->GetCommitTimestamp() != MAX_TS) {
    return preparation;
  }
  if (head_->GetTxnId() != txn_id) {
    preparation.conflict = true;
    return preparation;
  }
  preparation.undo_record      = head_;
  preparation.previous_deleted = head_->IsDeleted();
  head_->SetDeleted(deleted);
  return preparation;
}

void VersionChain::RestoreExistingWrite(UndoRecord *version, bool previous_deleted) {
  std::unique_lock<std::shared_mutex> lock(latch_);
  if (version != nullptr) {
    version->SetDeleted(previous_deleted);
  }
}

auto VersionChain::CanReclaimDelete(UndoRecord *expected_head, timestamp_t watermark) const -> bool {
  std::shared_lock<std::shared_mutex> lock(latch_);
  if (expected_head == nullptr || head_ != expected_head || !expected_head->IsDeleted()) {
    return false;
  }
  const timestamp_t commit_ts = expected_head->GetCommitTimestamp();
  return commit_ts != MAX_TS && commit_ts != ABORTED_TS && commit_ts <= watermark;
}

auto VersionChain::ResolveVisibility(timestamp_t read_ts, txn_id_t reader_txn_id) const -> VersionVisibilityResult {
  std::shared_lock<std::shared_mutex> lock(latch_);

  VersionVisibilityResult result;
  if (head_ == nullptr) {
    // 没有版本链：页面上的就是最新值
    result.state = VersionVisibilityState::READ_PAGE;
    return result;
  }

  // 页面保存 head_ 的写事务写入的值；沿链往回找第一个对快照可见的写者。
  // 可见写者是 head 时直接读页；否则读它“上一个版本”里保存的旧元组。
  const UndoRecord *newer = nullptr;
  for (const UndoRecord *cursor = head_; cursor != nullptr; cursor = cursor->GetPrev()) {
    const timestamp_t commit_ts = cursor->GetCommitTimestamp();
    if (commit_ts == ABORTED_TS) {
      // 已中止的写者：物理页已回滚；它若是链头，页面就是回滚后的旧值
      if (cursor == head_) {
        result.state = VersionVisibilityState::READ_PAGE;
        return result;
      }
      continue;
    }
    const bool visible = cursor->GetTxnId() == reader_txn_id ||
                         (commit_ts != MAX_TS && commit_ts <= read_ts);
    if (visible) {
      if (newer == nullptr) {
        result.state = cursor->IsDeleted() ? VersionVisibilityState::NOT_VISIBLE
                                           : VersionVisibilityState::READ_PAGE;
        return result;
      }
      if (newer->GetTuple() != nullptr) {
        result.state      = VersionVisibilityState::READ_UNDO;
        result.undo_tuple = newer->GetTuple()->Clone();
      }
      return result;
    }
    newer = cursor;
  }

  // 没有可见写者：最老版本的旧元组就是链外基线值
  if (newer != nullptr && newer->GetTuple() != nullptr) {
    result.state      = VersionVisibilityState::READ_UNDO;
    result.undo_tuple = newer->GetTuple()->Clone();
  }
  return result;
}

auto VersionChain::GetHead() const -> UndoRecord* {
  std::shared_lock<std::shared_mutex> lock(latch_);
  return head_;
}

auto VersionChain::GetVersionCount() const -> size_t {
  std::shared_lock<std::shared_mutex> lock(latch_);
  return version_count_;
}

auto VersionChain::NeedsGC() const -> bool {
  std::shared_lock<std::shared_mutex> lock(latch_);
  return version_count_ > GC_THRESHOLD;
}

auto VersionChain::PruneVersions(timestamp_t min_read_ts) -> size_t {
  std::unique_lock<std::shared_mutex> lock(latch_);
  size_t pruned = 0;

  // 先摘掉所有已中止的版本（它们的写入已被物理回滚）
  UndoRecord *prev = nullptr;
  UndoRecord *curr = head_;
  while (curr != nullptr) {
    UndoRecord *next = curr->GetPrev();
    if (curr->GetCommitTimestamp() == ABORTED_TS) {
      if (prev == nullptr) {
        head_ = next;
      } else {
        prev->SetPrev(next);
      }
      delete curr;
      --version_count_;
      ++pruned;
    } else {
      prev = curr;
    }
    curr = next;
  }

  // 再从尾部回收“所有活动快照都能看到”的旧版本
  while (head_ != nullptr) {
    UndoRecord *tail  = head_;
    UndoRecord *before = nullptr;
    while (tail->GetPrev() != nullptr) {
      before = tail;
      tail   = tail->GetPrev();
    }
    const timestamp_t commit_ts = tail->GetCommitTimestamp();
    if (commit_ts == MAX_TS || commit_ts == ABORTED_TS || commit_ts > min_read_ts) {
      break;
    }
    if (before == nullptr) {
      head_ = nullptr;
    } else {
      before->SetPrev(nullptr);
    }
    delete tail;
    --version_count_;
    ++pruned;
  }

  return pruned;
}

}  // namespace njudb
