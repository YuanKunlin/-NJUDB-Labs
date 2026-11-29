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
// Created by ziqi on 2025/10/30.
//

#include "lock_manager.h"
#include "../common/error.h"
#include <stdexcept>
#include <chrono>

namespace njudb {

namespace {

/// 多粒度锁兼容矩阵：行=已持有，列=新请求；下标顺序 S, X, IS, IX, SIX
constexpr bool kLockCompatibility[5][5] = {
    /*        S      X      IS     IX     SIX */
    /* S   */ {true, false, true, false, false},
    /* X   */ {false, false, false, false, false},
    /* IS  */ {true, false, true, true, true},
    /* IX  */ {false, false, true, true, false},
    /* SIX */ {false, false, true, false, false},
};

/// 合法升级方向：相同模式恒为 true，只允许“变强”，降级与无效转换返回 false
constexpr bool kLockUpgrade[5][5] = {
    /*        S      X      IS     IX     SIX */
    /* S   */ {true, true, false, false, true},
    /* X   */ {false, true, false, false, false},
    /* IS  */ {true, true, true, true, true},
    /* IX  */ {false, true, false, true, true},
    /* SIX */ {false, true, false, false, true},
};

auto IsLockCompatible(LockMode held, LockMode requested) -> bool
{
  return kLockCompatibility[static_cast<int>(held)][static_cast<int>(requested)];
}

auto IsLockUpgrade(LockMode old_mode, LockMode new_mode) -> bool
{
  return kLockUpgrade[static_cast<int>(old_mode)][static_cast<int>(new_mode)];
}

}  // namespace

static void UntrackPageLock(Transaction *txn, const page_id_t &page_id, LockMode lock_mode);
static void UntrackTupleLock(Transaction *txn, const RID &rid, LockMode lock_mode);

//===--------------------------------------------------------------------===//
// LockRequestQueue Implementation
//===--------------------------------------------------------------------===//

auto LockRequestQueue::CanGrant(txn_id_t txn_id, LockMode lock_mode) const -> bool {
  // 只和“已经授予给其他事务”的锁比较兼容性；自己的旧请求、尚未授予的等待请求都不参与
  for (const auto &request : request_queue_) {
    if (!request.granted_ || request.txn_id_ == txn_id) {
      continue;
    }
    if (!IsLockCompatible(request.lock_mode_, lock_mode)) {
      return false;
    }
  }
  return true;
}

//===--------------------------------------------------------------------===//
// Lock Compatibility Matrix
//===--------------------------------------------------------------------===//

auto LockManager::AreLocksCompatible(LockMode held, LockMode requested) const -> bool {
  return IsLockCompatible(held, requested);
}

auto LockManager::CanLockUpgrade(LockMode old_mode, LockMode new_mode) const -> bool {
  return IsLockUpgrade(old_mode, new_mode);
}

//===--------------------------------------------------------------------===//
// Helper Methods
//===--------------------------------------------------------------------===//

void LockManager::CleanupLockRequest(LockRequestQueue *lock_queue, txn_id_t txn_id) {
  lock_queue->request_queue_.remove_if(
    [txn_id](const LockRequest &req) { return req.txn_id_ == txn_id; }
  );
  if (lock_queue->upgrading_ && lock_queue->upgrading_txn_id_ == txn_id) {
    lock_queue->upgrading_ = false;
    lock_queue->upgrading_txn_id_ = INVALID_TXN_ID;
  }
}

void LockManager::HandleDeadlockAbort(LockRequestQueue *lock_queue, Transaction *txn, const std::string &lock_type) {
  txn_id_t txn_id = txn->GetTxnId();
  
  // Clean up request and upgrading state
  CleanupLockRequest(lock_queue, txn_id);
  
  // Remove from wait-for graph
  RemoveEdge(txn_id);
  
  // Mark transaction as aborted
  txn->SetState(TxnState::ABORTED);
  
  // Throw exception to propagate abort to upper layers
  throw NJUDBException_(NJUDB_TXN_ABORTED, "LockManager", lock_type, 
                        fmt::format("Transaction {} aborted due to deadlock", txn_id));
}

void LockManager::ReleaseWoundedTransactionLocks(Transaction *txn) {
  txn_id_t txn_id = txn->GetTxnId();

  auto release_from_map = [this, txn_id](auto &lock_map, const auto &resource, auto untrack_lock) {
    auto map_iter = lock_map.find(resource);
    if (map_iter == lock_map.end()) {
      return;
    }

    auto lock_queue = map_iter->second;
    auto request_iter = lock_queue->FindRequest(txn_id);
    if (request_iter == lock_queue->request_queue_.end()) {
      return;
    }

    LockMode mode = request_iter->lock_mode_;
    untrack_lock(mode);
    lock_queue->request_queue_.erase(request_iter);
    GrantWaitingLocks(lock_queue.get());
    lock_queue->cv_.notify_all();

    if (lock_queue->request_queue_.empty()) {
      lock_map.erase(map_iter);
    }
  };

  auto release_table_locks = [this, txn, &release_from_map](auto *lock_set) {
    std::vector<table_id_t> resources(lock_set->begin(), lock_set->end());
    for (table_id_t table_id : resources) {
      release_from_map(table_lock_map_, table_id, [this, txn, table_id](LockMode mode) {
        UntrackTableLock(txn, table_id, mode);
      });
    }
  };

  auto release_page_locks = [this, txn, &release_from_map](auto *lock_set) {
    std::vector<page_id_t> resources(lock_set->begin(), lock_set->end());
    for (page_id_t page_id : resources) {
      release_from_map(page_lock_map_, page_id, [txn, page_id](LockMode mode) {
        UntrackPageLock(txn, page_id, mode);
      });
    }
  };

  auto release_tuple_locks = [this, txn, &release_from_map](auto *lock_set) {
    std::vector<RID> resources(lock_set->begin(), lock_set->end());
    for (const RID &rid : resources) {
      release_from_map(tuple_lock_map_, rid, [txn, &rid](LockMode mode) {
        UntrackTupleLock(txn, rid, mode);
      });
    }
  };

  release_tuple_locks(txn->GetSharedTupleLockSet());
  release_tuple_locks(txn->GetExclusiveTupleLockSet());
  release_page_locks(txn->GetSharedPageLockSet());
  release_page_locks(txn->GetExclusivePageLockSet());
  release_table_locks(txn->GetSharedTableLockSet());
  release_table_locks(txn->GetExclusiveTableLockSet());
  release_table_locks(txn->GetIntentionSharedTableLockSet());
  release_table_locks(txn->GetIntentionExclusiveTableLockSet());
  release_table_locks(txn->GetSharedIntentionExclusiveTableLockSet());

  RemoveEdge(txn_id);
}

void LockManager::GrantWaitingLocks(LockRequestQueue *lock_queue) {
  for (auto &request : lock_queue->request_queue_) {
    if (request.granted_) {
      continue;
    }
    
    bool compatible = true;
    for (const auto &granted_req : lock_queue->request_queue_) {
      if (!granted_req.granted_) {
        break;
      }
      if (granted_req.txn_id_ == request.txn_id_) {
        continue;
      }
      if (!AreLocksCompatible(granted_req.lock_mode_, request.lock_mode_)) {
        compatible = false;
        break;
      }
    }
    
    if (compatible) {
      request.granted_ = true;
    } else {
      break; // FIFO - stop here
    }
  }
}

auto LockManager::GetTransaction(txn_id_t txn_id) -> std::shared_ptr<Transaction> {
  if (txn_mgr_ == nullptr) {
    return nullptr;
  }
  return txn_mgr_->GetTransactionShared(txn_id);
}

void LockManager::TrackTableLock(Transaction *txn, table_id_t table_id, LockMode lock_mode) {
  switch (lock_mode) {
    case LockMode::SHARED:
      txn->GetSharedTableLockSet()->insert(table_id);
      break;
    case LockMode::EXCLUSIVE:
      txn->GetExclusiveTableLockSet()->insert(table_id);
      break;
    case LockMode::INTENTION_SHARED:
      txn->GetIntentionSharedTableLockSet()->insert(table_id);
      break;
    case LockMode::INTENTION_EXCLUSIVE:
      txn->GetIntentionExclusiveTableLockSet()->insert(table_id);
      break;
    case LockMode::SHARED_INTENTION_EXCLUSIVE:
      txn->GetSharedIntentionExclusiveTableLockSet()->insert(table_id);
      break;
  }
}

void LockManager::UntrackTableLock(Transaction *txn, table_id_t table_id, LockMode lock_mode) {
  switch (lock_mode) {
    case LockMode::SHARED:
      txn->GetSharedTableLockSet()->erase(table_id);
      break;
    case LockMode::EXCLUSIVE:
      txn->GetExclusiveTableLockSet()->erase(table_id);
      break;
    case LockMode::INTENTION_SHARED:
      txn->GetIntentionSharedTableLockSet()->erase(table_id);
      break;
    case LockMode::INTENTION_EXCLUSIVE:
      txn->GetIntentionExclusiveTableLockSet()->erase(table_id);
      break;
    case LockMode::SHARED_INTENTION_EXCLUSIVE:
      txn->GetSharedIntentionExclusiveTableLockSet()->erase(table_id);
      break;
  }
}

// Static helper functions for page lock tracking (used in lambdas)
static void TrackPageLock(Transaction *txn, const page_id_t &page_id, LockMode lock_mode) {
  if (lock_mode == LockMode::SHARED) {
    txn->GetSharedPageLockSet()->insert(page_id);
  } else if (lock_mode == LockMode::EXCLUSIVE) {
    txn->GetExclusivePageLockSet()->insert(page_id);
  }
}

static void UntrackPageLock(Transaction *txn, const page_id_t &page_id, LockMode /* lock_mode */) {
  txn->GetSharedPageLockSet()->erase(page_id);
  txn->GetExclusivePageLockSet()->erase(page_id);
}

// Static helper functions for tuple lock tracking (used in lambdas)
static void TrackTupleLock(Transaction *txn, const RID &rid, LockMode lock_mode) {
  if (lock_mode == LockMode::SHARED) {
    txn->GetSharedTupleLockSet()->insert(rid);
  } else if (lock_mode == LockMode::EXCLUSIVE) {
    txn->GetExclusiveTupleLockSet()->insert(rid);
  }
}

static void UntrackTupleLock(Transaction *txn, const RID &rid, LockMode /* lock_mode */) {
  txn->GetSharedTupleLockSet()->erase(rid);
  txn->GetExclusiveTupleLockSet()->erase(rid);
}

//===--------------------------------------------------------------------===//
// Deadlock Prevention
//===--------------------------------------------------------------------===//

auto LockManager::ApplyPreventionProtocol(Transaction *txn,
                                          LockRequestQueue *queue,
                                          LockMode lock_mode) -> PreventionAction {
  // 收集与请求不兼容的已授予持有者
  std::vector<std::shared_ptr<Transaction>> conflicting_holders;
  for (const auto &request : queue->request_queue_) {
    if (request.granted_ && request.txn_id_ != txn->GetTxnId() &&
        !AreLocksCompatible(request.lock_mode_, lock_mode)) {
      auto holder = GetTransaction(request.txn_id_);
      if (holder != nullptr) {
        conflicting_holders.push_back(std::move(holder));
      }
    }
  }
  if (conflicting_holders.empty()) {
    return PreventionAction::GRANT;
  }

  switch (deadlock_policy_) {
    case DeadlockPolicy::WAIT_DIE:
      // 老事务可以等待，年轻事务一旦碰上更老的持有者就中止自己
      for (const auto &holder : conflicting_holders) {
        if (holder->GetTimestamp() < txn->GetTimestamp()) {
          return PreventionAction::ABORT_SELF;
        }
      }
      return PreventionAction::WAIT;
    case DeadlockPolicy::WOUND_WAIT:
      // 老事务 wound 掉年轻的持有者，年轻事务等待
      for (const auto &holder : conflicting_holders) {
        if (holder->GetTimestamp() > txn->GetTimestamp()) {
          return PreventionAction::ABORT_HOLDERS;
        }
      }
      return PreventionAction::WAIT;
    default: return PreventionAction::WAIT;
  }
}

//===--------------------------------------------------------------------===//
// Deadlock Detection
//===--------------------------------------------------------------------===//

void LockManager::BuildWaitForGraph() {
  wait_for_graph_.clear();

  auto add_edges = [this](auto &lock_map) {
    for (auto &[resource, queue] : lock_map) {
      for (const auto &request : queue->request_queue_) {
        if (request.granted_) {
          continue;
        }
        for (const auto &granted : queue->request_queue_) {
          if (granted.granted_ && granted.txn_id_ != request.txn_id_ &&
              !AreLocksCompatible(granted.lock_mode_, request.lock_mode_)) {
            AddEdge(request.txn_id_, granted.txn_id_);
          }
        }
      }
    }
  };

  add_edges(table_lock_map_);
  add_edges(page_lock_map_);
  add_edges(tuple_lock_map_);
}

auto LockManager::HasCycle(txn_id_t *abort_txn_id) -> bool {
  *abort_txn_id = INVALID_TXN_ID;
  std::unordered_set<txn_id_t> visited;
  std::unordered_set<txn_id_t> rec_stack;
  for (const auto &pair : wait_for_graph_) {
    if (visited.find(pair.first) == visited.end()) {
      if (DFS(pair.first, visited, rec_stack, abort_txn_id)) {
        return true;
      }
    }
  }
  return false;
}

auto LockManager::DFS(txn_id_t txn_id,
                      std::unordered_set<txn_id_t> &visited,
                      std::unordered_set<txn_id_t> &rec_stack,
                      txn_id_t *abort_txn_id) -> bool {
  visited.insert(txn_id);
  rec_stack.insert(txn_id);

  auto graph_iter = wait_for_graph_.find(txn_id);
  if (graph_iter != wait_for_graph_.end()) {
    for (txn_id_t neighbor : graph_iter->second) {
      if (rec_stack.find(neighbor) != rec_stack.end()) {
        // 找到环：在环上选最年轻（时间戳最大）的事务作为牺牲者
        txn_id_t candidate = neighbor;
        auto     current   = GetTransaction(txn_id);
        auto     next      = GetTransaction(neighbor);
        if (current != nullptr && next != nullptr && current->GetTimestamp() > next->GetTimestamp()) {
          candidate = txn_id;
        }
        if (*abort_txn_id == INVALID_TXN_ID) {
          *abort_txn_id = candidate;
        } else {
          auto best = GetTransaction(*abort_txn_id);
          auto cand = GetTransaction(candidate);
          if (best != nullptr && cand != nullptr && cand->GetTimestamp() > best->GetTimestamp()) {
            *abort_txn_id = candidate;
          }
        }
        rec_stack.erase(txn_id);
        return true;
      }
      if (visited.find(neighbor) == visited.end()) {
        if (DFS(neighbor, visited, rec_stack, abort_txn_id)) {
          rec_stack.erase(txn_id);
          return true;
        }
      }
    }
  }
  rec_stack.erase(txn_id);
  return false;
}

void LockManager::AddEdge(txn_id_t t1, txn_id_t t2) {
  wait_for_graph_[t1].push_back(t2);
}

void LockManager::RemoveEdge(txn_id_t txn_id) {
  wait_for_graph_.erase(txn_id);
  
  for (auto &pair : wait_for_graph_) {
    auto &vec = pair.second;
    vec.erase(std::remove(vec.begin(), vec.end(), txn_id), vec.end());
  }
}

auto LockManager::GetEdgeList() -> std::vector<std::pair<txn_id_t, txn_id_t>> {
  std::lock_guard<std::mutex> lock(waits_for_latch_);
  std::vector<std::pair<txn_id_t, txn_id_t>> edges;
  
  for (const auto &pair : wait_for_graph_) {
    for (txn_id_t neighbor : pair.second) {
      edges.emplace_back(pair.first, neighbor);
    }
  }
  
  return edges;
}

//===--------------------------------------------------------------------===//
// Generic Lock/Unlock Implementation
//===--------------------------------------------------------------------===//

template<typename ResourceId>
auto LockManager::GenericLock(
  Transaction *txn,
  LockMode lock_mode,
  const ResourceId &resource_id,
  std::unordered_map<ResourceId, std::shared_ptr<LockRequestQueue>> &lock_map,
  std::function<void(Transaction*, const ResourceId&, LockMode)> track_lock,
  std::function<void(Transaction*, const ResourceId&, LockMode)> untrack_lock,
  const std::string &lock_type_name
) -> bool {
  std::unique_lock<std::mutex> guard(latch_);
  const txn_id_t txn_id = txn->GetTxnId();

  // 事务状态检查：已中止/已提交的事务不能再拿新锁；进入收缩阶段后也不能再加锁
  if (txn->GetState() == TxnState::ABORTED || txn->GetState() == TxnState::COMMITTED) {
    throw std::logic_error(fmt::format("{}: transaction {} is not active", lock_type_name, txn_id));
  }
  if (txn->GetState() == TxnState::SHIRNKING) {
    txn->SetState(TxnState::ABORTED);
    throw std::logic_error(
        fmt::format("{}: transaction {} cannot acquire lock in shrinking phase", lock_type_name, txn_id));
  }

  // 找到（或创建）该资源的锁请求队列
  auto &queue_holder = lock_map[resource_id];
  if (queue_holder == nullptr) {
    queue_holder = std::make_shared<LockRequestQueue>();
  }
  auto *queue = queue_holder.get();

  auto     request_iter = queue->FindRequest(txn_id);
  LockMode old_mode     = lock_mode;
  bool     is_upgrade   = false;
  if (request_iter != queue->request_queue_.end()) {
    old_mode = request_iter->lock_mode_;
    if (old_mode == lock_mode && request_iter->granted_) {
      return true;  // 同一模式重复申请：幂等
    }
    if (old_mode != lock_mode) {
      if (!CanLockUpgrade(old_mode, lock_mode)) {
        txn->SetState(TxnState::ABORTED);
        CleanupLockRequest(queue, txn_id);
        if (queue->request_queue_.empty()) {
          lock_map.erase(resource_id);
        }
        throw std::logic_error(
            fmt::format("{}: invalid lock upgrade on resource", lock_type_name));
      }
      is_upgrade = true;
      // 同一资源同时只允许一个升级者，其他升级请求先等它完成
      while (queue->upgrading_ && queue->upgrading_txn_id_ != txn_id) {
        queue->cv_.wait(guard);
        auto current = queue->FindRequest(txn_id);
        if (current == queue->request_queue_.end()) {
          return false;  // 等升级期间本事务被中止并清理
        }
      }
      request_iter              = queue->FindRequest(txn_id);
      request_iter->lock_mode_  = lock_mode;
      request_iter->granted_    = false;
      queue->upgrading_         = true;
      queue->upgrading_txn_id_  = txn_id;
    }
    // 同一模式但尚未授予：说明之前已经在等待，继续走等待流程
  } else {
    queue->request_queue_.emplace_back(txn_id, lock_mode);
    request_iter = std::prev(queue->request_queue_.end());
  }

  // 能否立即授予：与已授予者兼容，且自己之前没有更早的等待者（保持 FIFO）
  bool can_grant = queue->CanGrant(txn_id, lock_mode);
  if (can_grant) {
    for (auto iter = queue->request_queue_.begin(); iter != request_iter; ++iter) {
      if (!iter->granted_) {
        can_grant = false;
        break;
      }
    }
  }

  if (can_grant) {
    request_iter->granted_ = true;
    if (is_upgrade) {
      untrack_lock(txn, resource_id, old_mode);
      track_lock(txn, resource_id, lock_mode);
      if (queue->upgrading_txn_id_ == txn_id) {
        queue->upgrading_        = false;
        queue->upgrading_txn_id_ = INVALID_TXN_ID;
      }
    } else {
      track_lock(txn, resource_id, lock_mode);
    }
    RemoveEdge(txn_id);
    return true;
  }

  // 中止一个事务：清掉它可能挂着的等待请求、释放已持有的锁并标记为 ABORTED
  auto abort_transaction = [this](txn_id_t victim_id) {
    auto victim = GetTransaction(victim_id);
    if (victim == nullptr) {
      return;
    }
    auto remove_pending = [this, victim_id](auto &lock_map) {
      for (auto it = lock_map.begin(); it != lock_map.end();) {
        auto queue_ptr  = it->second;
        auto request_it = queue_ptr->FindRequest(victim_id);
        if (request_it != queue_ptr->request_queue_.end() && !request_it->granted_) {
          queue_ptr->request_queue_.erase(request_it);
          if (queue_ptr->upgrading_ && queue_ptr->upgrading_txn_id_ == victim_id) {
            queue_ptr->upgrading_        = false;
            queue_ptr->upgrading_txn_id_ = INVALID_TXN_ID;
          }
          GrantWaitingLocks(queue_ptr.get());
          queue_ptr->cv_.notify_all();
        }
        if (queue_ptr->request_queue_.empty()) {
          it = lock_map.erase(it);
        } else {
          ++it;
        }
      }
    };
    remove_pending(table_lock_map_);
    remove_pending(page_lock_map_);
    remove_pending(tuple_lock_map_);
    ReleaseWoundedTransactionLocks(victim.get());
    victim->SetState(TxnState::ABORTED);
  };

  if (deadlock_policy_ != DeadlockPolicy::DETECTION) {
    // Wait-Die / Wound-Wait：交给死锁预防策略决定等待还是中止
    auto action = ApplyPreventionProtocol(txn, queue, lock_mode);
    if (action == PreventionAction::GRANT) {
      request_iter->granted_ = true;
      if (is_upgrade) {
        untrack_lock(txn, resource_id, old_mode);
        track_lock(txn, resource_id, lock_mode);
        if (queue->upgrading_txn_id_ == txn_id) {
          queue->upgrading_        = false;
          queue->upgrading_txn_id_ = INVALID_TXN_ID;
        }
      } else {
        track_lock(txn, resource_id, lock_mode);
      }
      RemoveEdge(txn_id);
      return true;
    }
    if (action == PreventionAction::ABORT_SELF) {
      // 年轻事务遇到更老的持有者：释放自己已持有的锁并中止，返回 false 让上层处理
      abort_transaction(txn_id);
      return false;
    }
    if (action == PreventionAction::ABORT_HOLDERS) {
      // 老事务 wound 掉冲突的年轻持有者
      std::vector<txn_id_t> holders;
      for (const auto &other : queue->request_queue_) {
        if (other.granted_ && other.txn_id_ != txn_id &&
            !AreLocksCompatible(other.lock_mode_, lock_mode)) {
          holders.push_back(other.txn_id_);
        }
      }
      for (txn_id_t holder_id : holders) {
        abort_transaction(holder_id);
      }
      // wound 之后本请求可能已经可以被授予
      auto granted_iter = queue->FindRequest(txn_id);
      if (granted_iter != queue->request_queue_.end() && granted_iter->granted_ &&
          granted_iter->lock_mode_ == lock_mode) {
        if (is_upgrade) {
          untrack_lock(txn, resource_id, old_mode);
        }
        track_lock(txn, resource_id, lock_mode);
        if (queue->upgrading_txn_id_ == txn_id) {
          queue->upgrading_        = false;
          queue->upgrading_txn_id_ = INVALID_TXN_ID;
        }
        RemoveEdge(txn_id);
        return true;
      }
    }
  } else {
    // 等待图检测策略：重建等待图，有环就把最年轻的环上事务作为牺牲者
    BuildWaitForGraph();
    txn_id_t victim_id = INVALID_TXN_ID;
    if (HasCycle(&victim_id)) {
      if (victim_id == txn_id || victim_id == INVALID_TXN_ID) {
        return false;
      }
      abort_transaction(victim_id);
    }
  }

  // 等待授予：条件变量只表示队列可能变化，必须循环重新检查
  while (true) {
    auto current = queue->FindRequest(txn_id);
    if (current == queue->request_queue_.end()) {
      return false;  // 等待期间被中止并清理
    }
    if (current->granted_ && current->lock_mode_ == lock_mode) {
      if (is_upgrade) {
        untrack_lock(txn, resource_id, old_mode);
      }
      track_lock(txn, resource_id, lock_mode);
      if (queue->upgrading_txn_id_ == txn_id) {
        queue->upgrading_        = false;
        queue->upgrading_txn_id_ = INVALID_TXN_ID;
      }
      RemoveEdge(txn_id);
      return true;
    }
    queue->cv_.wait(guard);
  }
}

template<typename ResourceId>
auto LockManager::GenericUnlock(
  Transaction *txn,
  const ResourceId &resource_id,
  std::unordered_map<ResourceId, std::shared_ptr<LockRequestQueue>> &lock_map,
  std::function<void(Transaction*, const ResourceId&, LockMode)> untrack_lock,
  bool force_unlock
) -> bool {
  std::unique_lock<std::mutex> guard(latch_);
  const txn_id_t txn_id = txn->GetTxnId();

  auto map_iter = lock_map.find(resource_id);
  if (map_iter == lock_map.end()) {
    if (force_unlock) {
      return true;  // 终结阶段允许“已经没有请求”的幂等释放
    }
    txn->SetState(TxnState::ABORTED);
    throw std::logic_error(fmt::format("Unlock: transaction {} does not hold the resource", txn_id));
  }
  auto queue     = map_iter->second;
  auto request_it = queue->FindRequest(txn_id);
  if (request_it == queue->request_queue_.end()) {
    if (force_unlock) {
      return true;
    }
    txn->SetState(TxnState::ABORTED);
    throw std::logic_error(fmt::format("Unlock: transaction {} does not hold the resource", txn_id));
  }

  const LockMode released_mode = request_it->lock_mode_;
  untrack_lock(txn, resource_id, released_mode);
  queue->request_queue_.erase(request_it);
  if (queue->upgrading_ && queue->upgrading_txn_id_ == txn_id) {
    queue->upgrading_        = false;
    queue->upgrading_txn_id_ = INVALID_TXN_ID;
  }
  // 释放后尝试把队列里能授予的等待请求都唤醒
  GrantWaitingLocks(queue.get());
  queue->cv_.notify_all();
  RemoveEdge(txn_id);
  if (queue->request_queue_.empty()) {
    lock_map.erase(map_iter);
  }

  // 2PL 阶段转换：普通释放进入收缩阶段；READ COMMITTED 提前释放读锁不算收缩
  if (!force_unlock && txn->GetState() == TxnState::GROWING) {
    const bool read_committed = txn->GetIsolationLevel() == IsolationLevel::READ_COMMITTED;
    if (!(read_committed && released_mode == LockMode::SHARED)) {
      txn->SetState(TxnState::SHIRNKING);
    }
  }
  return true;
}

//===--------------------------------------------------------------------===//
// Table Locking - Full Implementation
//===--------------------------------------------------------------------===//

auto LockManager::LockTable(Transaction *txn, LockMode lock_mode, table_id_t table_id) -> bool {
  return GenericLock<table_id_t>(
    txn, lock_mode, table_id, table_lock_map_,
    [this](Transaction *t, const table_id_t &tid, LockMode mode) { TrackTableLock(t, tid, mode); },
    [this](Transaction *t, const table_id_t &tid, LockMode mode) { UntrackTableLock(t, tid, mode); },
    "LockTable"
  );
}

auto LockManager::UnlockTable(Transaction *txn, table_id_t table_id) -> bool {
  return GenericUnlock<table_id_t>(
    txn, table_id, table_lock_map_,
    [this](Transaction *t, const table_id_t &tid, LockMode mode) { UntrackTableLock(t, tid, mode); }
  );
}

//===--------------------------------------------------------------------===//
// Page Locking - Full Implementation
//===--------------------------------------------------------------------===//

auto LockManager::LockPage(Transaction *txn, LockMode lock_mode, page_id_t page_id) -> bool {
  return GenericLock<page_id_t>(
    txn, lock_mode, page_id, page_lock_map_,
    TrackPageLock,
    UntrackPageLock,
    "LockPage"
  );
}

auto LockManager::UnlockPage(Transaction *txn, page_id_t page_id) -> bool {
  return GenericUnlock<page_id_t>(
    txn, page_id, page_lock_map_,
    UntrackPageLock
  );
}

//===--------------------------------------------------------------------===//
// Tuple Locking - Full Implementation
//===--------------------------------------------------------------------===//

auto LockManager::LockTuple(Transaction *txn, LockMode lock_mode, const RID &rid) -> bool {
  return GenericLock<RID>(
    txn, lock_mode, rid, tuple_lock_map_,
    TrackTupleLock,
    UntrackTupleLock,
    "LockTuple"
  );
}

auto LockManager::UnlockTuple(Transaction *txn, const RID &rid) -> bool {
  return GenericUnlock<RID>(
    txn, rid, tuple_lock_map_,
    UntrackTupleLock
  );
}

void LockManager::UnlockAll(Transaction *txn) {
  std::unique_lock<std::mutex> guard(latch_);
  const txn_id_t txn_id = txn->GetTxnId();

  // 按 记录 -> 页 -> 表 的顺序释放层次化锁
  auto release_one = [this, txn, txn_id](auto &lock_map, const auto &resource, LockMode mode, auto untrack) {
    auto map_iter = lock_map.find(resource);
    if (map_iter == lock_map.end()) {
      untrack(mode);
      return;
    }
    auto queue      = map_iter->second;
    auto request_it = queue->FindRequest(txn_id);
    if (request_it == queue->request_queue_.end()) {
      untrack(mode);
      return;
    }
    queue->request_queue_.erase(request_it);
    if (queue->upgrading_ && queue->upgrading_txn_id_ == txn_id) {
      queue->upgrading_        = false;
      queue->upgrading_txn_id_ = INVALID_TXN_ID;
    }
    GrantWaitingLocks(queue.get());
    queue->cv_.notify_all();
    if (queue->request_queue_.empty()) {
      lock_map.erase(map_iter);
    }
    untrack(mode);
  };

  {
    std::vector<RID> resources(txn->GetSharedTupleLockSet()->begin(), txn->GetSharedTupleLockSet()->end());
    for (const RID &rid : resources) {
      release_one(tuple_lock_map_, rid, LockMode::SHARED,
          [this, txn, &rid](LockMode mode) { UntrackTupleLock(txn, rid, mode); });
    }
  }
  {
    std::vector<RID> resources(txn->GetExclusiveTupleLockSet()->begin(), txn->GetExclusiveTupleLockSet()->end());
    for (const RID &rid : resources) {
      release_one(tuple_lock_map_, rid, LockMode::EXCLUSIVE,
          [this, txn, &rid](LockMode mode) { UntrackTupleLock(txn, rid, mode); });
    }
  }
  {
    std::vector<page_id_t> resources(
        txn->GetSharedPageLockSet()->begin(), txn->GetSharedPageLockSet()->end());
    for (page_id_t page_id : resources) {
      release_one(page_lock_map_, page_id, LockMode::SHARED,
          [txn, page_id](LockMode mode) { UntrackPageLock(txn, page_id, mode); });
    }
  }
  {
    std::vector<page_id_t> resources(
        txn->GetExclusivePageLockSet()->begin(), txn->GetExclusivePageLockSet()->end());
    for (page_id_t page_id : resources) {
      release_one(page_lock_map_, page_id, LockMode::EXCLUSIVE,
          [txn, page_id](LockMode mode) { UntrackPageLock(txn, page_id, mode); });
    }
  }

  auto release_table_set = [this, txn, &release_one](auto *lock_set, LockMode mode) {
    std::vector<table_id_t> resources(lock_set->begin(), lock_set->end());
    for (table_id_t table_id : resources) {
      release_one(table_lock_map_, table_id, mode,
          [this, txn, table_id](LockMode m) { UntrackTableLock(txn, table_id, m); });
    }
  };
  release_table_set(txn->GetSharedTableLockSet(), LockMode::SHARED);
  release_table_set(txn->GetExclusiveTableLockSet(), LockMode::EXCLUSIVE);
  release_table_set(txn->GetIntentionSharedTableLockSet(), LockMode::INTENTION_SHARED);
  release_table_set(txn->GetIntentionExclusiveTableLockSet(), LockMode::INTENTION_EXCLUSIVE);
  release_table_set(txn->GetSharedIntentionExclusiveTableLockSet(), LockMode::SHARED_INTENTION_EXCLUSIVE);

  RemoveEdge(txn_id);
}

}  // namespace njudb
