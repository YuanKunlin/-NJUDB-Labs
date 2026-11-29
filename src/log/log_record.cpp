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
// Created for Lab06 - Phase 1: Log Record Infrastructure
//

#include "log/log_record.h"
#include "storage/disk/disk_manager.h"
#include "../../common/micro.h"
#include <fmt/format.h>

namespace njudb {

//===--------------------------------------------------------------------===//
// Constructor implementations
//===--------------------------------------------------------------------===//

LogRecord::LogRecord(txn_id_t txn_id, lsn_t prev_lsn, LogRecordType type,
                     file_id_t file_id, page_id_t page_id, uint32_t offset, uint32_t length,
                     const char* old_data, const char* new_data, DiskManager* disk_manager,
                     ConcurrencyProtocol protocol)
    : txn_id_(txn_id), prev_lsn_(prev_lsn), log_record_type_(type),
      file_id_(file_id), page_id_(page_id), offset_(offset), length_(length),
      protocol_(protocol) {
  if (old_data == nullptr && new_data != nullptr) {
    operation_type_ = DataOperationType::INSERT;
  } else if (old_data != nullptr && new_data == nullptr) {
    operation_type_ = DataOperationType::DELETE;
  } else {
    operation_type_ = DataOperationType::UPDATE;
  }
  // Store filename for stability across restarts (CRITICAL FIX)
  if (disk_manager != nullptr) {
    file_name_ = disk_manager->GetFileName(file_id);
  }
  // Deep copy data
  if (old_data != nullptr && length > 0) {
    old_data_.assign(old_data, old_data + length);
  }
  if (new_data != nullptr && length > 0) {
    new_data_.assign(new_data, new_data + length);
  }
  size_ = GetSize();
}

LogRecord::LogRecord(txn_id_t txn_id, lsn_t prev_lsn, LogRecordType type,
                     lsn_t undo_next_lsn, file_id_t file_id, page_id_t page_id,
                     uint32_t offset, uint32_t length, const char* redo_data,
                     DiskManager* disk_manager)
    : LogRecord(txn_id, prev_lsn, type, undo_next_lsn, file_id, page_id, offset,
                length, redo_data,
                redo_data == nullptr ? DataOperationType::DELETE : DataOperationType::UPDATE,
                disk_manager) {}

LogRecord::LogRecord(txn_id_t txn_id, lsn_t prev_lsn, LogRecordType type,
                     lsn_t undo_next_lsn, file_id_t file_id, page_id_t page_id,
                     uint32_t offset, uint32_t length, const char* redo_data,
                     DataOperationType operation, DiskManager* disk_manager)
    : txn_id_(txn_id), prev_lsn_(prev_lsn), log_record_type_(type),
      file_id_(file_id), page_id_(page_id), offset_(offset), length_(length),
      operation_type_(operation), undo_next_lsn_(undo_next_lsn) {
  // Store filename for stability across restarts (CRITICAL FIX)
  if (disk_manager != nullptr) {
    file_name_ = disk_manager->GetFileName(file_id);
  }
  // CLR stores redo data (old_data from UPDATE for redo during recovery)
  if (redo_data != nullptr && length > 0) {
    new_data_.assign(redo_data, redo_data + length);
  }
  size_ = GetSize();
}

//===--------------------------------------------------------------------===//
// Serialization format:
//   [lsn: 4 bytes]
//   [size: 4 bytes]
//   [txn_id: 4 bytes]
//   [prev_lsn: 4 bytes]
//   [log_record_type: 1 byte]
//   
//   For UPDATE records, additionally:
//   [file_id: 4 bytes]
//   [page_id: 4 bytes]
//   [offset: 4 bytes]
//   [operation: 1 byte]
//   [protocol: 1 byte]
//   [old_size: 4 bytes]
//   [new_size: 4 bytes]
//   [old_data: old_size bytes]
//   [new_data: new_size bytes]
//   
//   For CLR records, additionally:
//   [undo_next_lsn: 4 bytes]
//   [file_id: 4 bytes]
//   [page_id: 4 bytes]
//   [offset: 4 bytes]
//   [operation: 1 byte]
//   [redo_size: 4 bytes]
//   [new_data: redo_size bytes] (redo data)
//===--------------------------------------------------------------------===//

auto LogRecord::GetSize() const -> size_t {
  // 公共头：lsn(4) + size(4) + txn_id(4) + prev_lsn(4) + type(1)
  constexpr size_t kHeaderSize = sizeof(lsn_t) + sizeof(uint32_t) + sizeof(txn_id_t) +
                                 sizeof(lsn_t) + sizeof(LogRecordType);
  switch (log_record_type_) {
    case LogRecordType::BEGIN: return kHeaderSize + 1;
    case LogRecordType::COMMIT:
    case LogRecordType::ABORT:
    case LogRecordType::CHECKPOINT_BEGIN: return kHeaderSize;
    case LogRecordType::CHECKPOINT_END: return kHeaderSize + sizeof(uint32_t) + checkpoint_data_.size();
    case LogRecordType::UPDATE:
      return kHeaderSize + sizeof(file_id_t) + sizeof(uint32_t) + file_name_.size() +
             sizeof(page_id_t) + sizeof(uint32_t) + 1 + 1 + sizeof(uint32_t) + sizeof(uint32_t) +
             old_data_.size() + new_data_.size();
    case LogRecordType::CLR:
      return kHeaderSize + sizeof(lsn_t) + sizeof(file_id_t) + sizeof(uint32_t) + file_name_.size() +
             sizeof(page_id_t) + sizeof(uint32_t) + sizeof(DataOperationType) +
             sizeof(uint32_t) + new_data_.size();
    case LogRecordType::INVALID:
    default:
      NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Cannot compute size of invalid log record");
  }
}

auto LogRecord::SerializeTo(char* buffer) const -> size_t {
  const size_t total_size = GetSize();
  char        *cursor     = buffer;

  auto write_bytes = [&cursor](const void *data, size_t size) {
    if (size > 0) {
      memcpy(cursor, data, size);
      cursor += size;
    }
  };
  auto write_u32 = [&write_bytes](uint32_t value) { write_bytes(&value, sizeof(value)); };
  auto write_i32 = [&write_bytes](int32_t value) { write_bytes(&value, sizeof(value)); };

  write_i32(lsn_);
  write_u32(static_cast<uint32_t>(total_size));
  write_i32(txn_id_);
  write_i32(prev_lsn_);
  write_bytes(&log_record_type_, sizeof(log_record_type_));

  switch (log_record_type_) {
    case LogRecordType::BEGIN: {
      const uint8_t protocol = static_cast<uint8_t>(protocol_);
      write_bytes(&protocol, sizeof(protocol));
      break;
    }
    case LogRecordType::COMMIT:
    case LogRecordType::ABORT:
    case LogRecordType::CHECKPOINT_BEGIN:
      break;
    case LogRecordType::CHECKPOINT_END:
      write_u32(static_cast<uint32_t>(checkpoint_data_.size()));
      write_bytes(checkpoint_data_.data(), checkpoint_data_.size());
      break;
    case LogRecordType::UPDATE: {
      write_i32(file_id_);
      write_u32(static_cast<uint32_t>(file_name_.size()));
      write_bytes(file_name_.data(), file_name_.size());
      write_i32(page_id_);
      write_u32(offset_);
      write_bytes(&operation_type_, sizeof(operation_type_));
      const uint8_t protocol = static_cast<uint8_t>(protocol_);
      write_bytes(&protocol, sizeof(protocol));
      write_u32(static_cast<uint32_t>(old_data_.size()));
      write_u32(static_cast<uint32_t>(new_data_.size()));
      write_bytes(old_data_.data(), old_data_.size());
      write_bytes(new_data_.data(), new_data_.size());
      break;
    }
    case LogRecordType::CLR:
      write_i32(undo_next_lsn_);
      write_i32(file_id_);
      write_u32(static_cast<uint32_t>(file_name_.size()));
      write_bytes(file_name_.data(), file_name_.size());
      write_i32(page_id_);
      write_u32(offset_);
      write_bytes(&operation_type_, sizeof(operation_type_));
      write_u32(static_cast<uint32_t>(new_data_.size()));
      write_bytes(new_data_.data(), new_data_.size());
      break;
    default:
      NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Cannot serialize invalid log record");
  }

  NJUDB_ASSERT(static_cast<size_t>(cursor - buffer) == total_size, "Log record size mismatch");
  return total_size;
}

auto LogRecord::DeserializeFrom(const char* buffer, size_t buffer_size) -> LogRecord {
  constexpr size_t kHeaderSize = sizeof(lsn_t) + sizeof(uint32_t) + sizeof(txn_id_t) +
                                 sizeof(lsn_t) + sizeof(LogRecordType);
  if (buffer == nullptr || buffer_size < MIN_RECORD_SIZE || buffer_size > MAX_RECORD_SIZE) {
    NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Log record buffer is truncated or too large");
  }

  const char *cursor = buffer;
  auto read_bytes = [&cursor, &buffer, buffer_size](void *out, size_t size) {
    if (static_cast<size_t>(cursor - buffer) + size > buffer_size) {
      NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Log record buffer is truncated");
    }
    memcpy(out, cursor, size);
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

  LogRecord record;
  record.lsn_ = read_i32();
  const uint32_t stored_size = read_u32();
  if (stored_size < MIN_RECORD_SIZE || stored_size > MAX_RECORD_SIZE || stored_size != buffer_size) {
    NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Log record length mismatch");
  }
  record.size_    = stored_size;
  record.txn_id_  = read_i32();
  record.prev_lsn_ = read_i32();
  read_bytes(&record.log_record_type_, sizeof(record.log_record_type_));

  switch (record.log_record_type_) {
    case LogRecordType::BEGIN: {
      uint8_t protocol = 0;
      read_bytes(&protocol, sizeof(protocol));
      if (protocol != static_cast<uint8_t>(ConcurrencyProtocol::TWO_PHASE_LOCKING) &&
          protocol != static_cast<uint8_t>(ConcurrencyProtocol::MVCC)) {
        NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Invalid protocol in BEGIN record");
      }
      record.protocol_ = static_cast<ConcurrencyProtocol>(protocol);
      break;
    }
    case LogRecordType::COMMIT:
    case LogRecordType::ABORT:
    case LogRecordType::CHECKPOINT_BEGIN:
      break;
    case LogRecordType::CHECKPOINT_END: {
      const uint32_t data_size = read_u32();
      record.checkpoint_data_.resize(data_size);
      read_bytes(record.checkpoint_data_.data(), data_size);
      break;
    }
    case LogRecordType::UPDATE: {
      record.file_id_ = read_i32();
      const uint32_t name_size = read_u32();
      record.file_name_.resize(name_size);
      read_bytes(record.file_name_.data(), name_size);
      record.page_id_ = read_i32();
      record.offset_  = read_u32();
      read_bytes(&record.operation_type_, sizeof(record.operation_type_));
      uint8_t protocol = 0;
      read_bytes(&protocol, sizeof(protocol));
      record.protocol_ = static_cast<ConcurrencyProtocol>(protocol);
      if (record.operation_type_ != DataOperationType::INSERT &&
          record.operation_type_ != DataOperationType::UPDATE &&
          record.operation_type_ != DataOperationType::DELETE) {
        NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Invalid operation in UPDATE record");
      }
      if (record.protocol_ != ConcurrencyProtocol::TWO_PHASE_LOCKING &&
          record.protocol_ != ConcurrencyProtocol::MVCC) {
        NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Invalid protocol in UPDATE record");
      }
      const uint32_t old_size = read_u32();
      const uint32_t new_size = read_u32();
      record.old_data_.resize(old_size);
      read_bytes(record.old_data_.data(), old_size);
      record.new_data_.resize(new_size);
      read_bytes(record.new_data_.data(), new_size);
      record.length_ = old_size > 0 ? old_size : new_size;
      break;
    }
    case LogRecordType::CLR: {
      record.undo_next_lsn_ = read_i32();
      record.file_id_       = read_i32();
      const uint32_t name_size = read_u32();
      record.file_name_.resize(name_size);
      read_bytes(record.file_name_.data(), name_size);
      record.page_id_ = read_i32();
      record.offset_  = read_u32();
      read_bytes(&record.operation_type_, sizeof(record.operation_type_));
      if (record.operation_type_ != DataOperationType::INSERT &&
          record.operation_type_ != DataOperationType::UPDATE &&
          record.operation_type_ != DataOperationType::DELETE) {
        NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Invalid operation in CLR record");
      }
      const uint32_t redo_size = read_u32();
      record.new_data_.resize(redo_size);
      read_bytes(record.new_data_.data(), redo_size);
      record.length_ = redo_size;
      break;
    }
    default:
      NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Invalid log record type");
  }

  if (static_cast<size_t>(cursor - buffer) != buffer_size) {
    NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, "Log record has trailing bytes");
  }
  return record;
}

auto LogRecord::ToString() const -> std::string {
  std::string type_str;
  switch (log_record_type_) {
    case LogRecordType::INVALID:       type_str = "INVALID"; break;
    case LogRecordType::BEGIN:         type_str = "BEGIN"; break;
    case LogRecordType::COMMIT:        type_str = "COMMIT"; break;
    case LogRecordType::ABORT:         type_str = "ABORT"; break;
    case LogRecordType::UPDATE:        type_str = "UPDATE"; break;
    case LogRecordType::CLR:           type_str = "CLR"; break;
    case LogRecordType::CHECKPOINT_BEGIN: type_str = "CHECKPOINT_BEGIN"; break;
    case LogRecordType::CHECKPOINT_END:   type_str = "CHECKPOINT_END"; break;
    default:                           type_str = "UNKNOWN"; break;
  }
  
  std::string result = fmt::format(
      "LogRecord[LSN={}, Type={}, TxnId={}, PrevLSN={}, Size={}",
      lsn_, type_str, txn_id_, prev_lsn_, size_);
  
  switch (log_record_type_) {
    case LogRecordType::BEGIN:
      result += fmt::format(", Protocol={}", 
                           protocol_ == ConcurrencyProtocol::TWO_PHASE_LOCKING ? "2PL" : "MVCC");
      break;
      
    case LogRecordType::CHECKPOINT_END:
      result += fmt::format(", CheckpointDataSize={}", checkpoint_data_.size());
      break;
      
    case LogRecordType::UPDATE:
      result += fmt::format(", FileId={}, PageId={}, Offset={}, Length={}, Operation={}, Protocol={}",
                           file_id_, page_id_, offset_, length_, static_cast<int>(operation_type_),
                           protocol_ == ConcurrencyProtocol::TWO_PHASE_LOCKING ? "2PL" : "MVCC");
      break;
      
    case LogRecordType::CLR:
      result += fmt::format(", UndoNextLSN={}, FileId={}, PageId={}, Offset={}, Length={}, Operation={}",
                           undo_next_lsn_, file_id_, page_id_, offset_, length_, static_cast<int>(operation_type_));
      break;
      
    default:
      // No additional fields to print
      break;
  }
  
  result += "]";
  return result;
}

auto LogRecord::ResolveFileId(DiskManager* disk_manager) const -> file_id_t {
  // CRITICAL: Resolve filename to current file_id
  // This handles the case where file descriptors change after system restart
  if (file_name_.empty()) {
    // Fallback to stored file_id (for backward compatibility or in-memory recovery)
    return file_id_;
  }
  
  // Use DiskManager to get current file_id for this filename
  file_id_t current_fid = disk_manager->GetFileId(file_name_);
  if (current_fid == INVALID_FILE_ID) {
    // File not currently open - this shouldn't happen during recovery
    // because DatabaseHandle.Open() should have opened all tables
    // Try to open it (may fail if filename format doesn't match)
    try {
      current_fid = disk_manager->OpenFile(file_name_);
    } catch (...) {
      // If open fails, throw a more informative error
      throw std::runtime_error(fmt::format(
          "Failed to resolve file_id for filename '{}'. "
          "File not found in DiskManager and cannot be opened.", file_name_));
    }
  }
  
  return current_fid;
}

auto LogRecord::GetTableName() const -> std::string {
  // Extract table name from filename
  // Filename format: {db_name}/{table_name}.tab (or .idx for indexes)
  // Example: "./test_recovery_xxx/crash_test_table.tab" -> "crash_test_table"
  
  if (file_name_.empty()) {
    return "";
  }
  
  // Use OBJNAME_FROM_FILENAME macro which does: std::filesystem::path(filename).stem().string()
  return OBJNAME_FROM_FILENAME(file_name_);
}

}  // namespace njudb
