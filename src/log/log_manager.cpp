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
// Created by ziqi on 2024/7/18.
// Lab06 - Phase 2: Log Manager Implementation
//

#include "log_manager.h"
#include <cerrno>
#include <filesystem>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>

namespace njudb {

//===--------------------------------------------------------------------===//
// Constructor and Initialization
//===--------------------------------------------------------------------===//

LogManager::LogManager(DiskManager *disk_manager, 
                       const std::string &log_file_name,
                       size_t log_buffer_size)
    : disk_manager_(disk_manager),
      log_file_name_(log_file_name),
      log_buffer_size_(log_buffer_size),
      flush_buffer_size_(log_buffer_size) {
    
    // Allocate log buffers
    log_buffer_ = new char[log_buffer_size_];
    flush_buffer_ = new char[flush_buffer_size_];
    
    // Initialize buffers to zero
    memset(log_buffer_, 0, log_buffer_size_);
    memset(flush_buffer_, 0, flush_buffer_size_);
    
    // Initialize log file
    InitializeLogFile();
    
    // Start background flush thread
    StartFlushThread();
}

LogManager::~LogManager() {
    // Stop flush thread
    StopFlushThread();
    
    // Final flush
    FlushLog();
    
    // Close log file
    if (log_file_.is_open()) {
        log_file_.close();
    }
    
    // Free buffers
    delete[] log_buffer_;
    delete[] flush_buffer_;
}

void LogManager::InitializeLogFile() {
  namespace fs = std::filesystem;
  const bool exists = fs::exists(log_file_name_);

  if (!exists) {
    // 新建日志文件：先写一个带默认值的 4KB 文件头
    LogFileHeader header;
    char          header_buf[LogFileHeader::HEADER_SIZE];
    header.SerializeTo(header_buf);
    std::ofstream out(log_file_name_, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
      NJUDB_THROW(NJUDB_FILE_OPEN_ERROR, fmt::format("Cannot create log file: {}", log_file_name_));
    }
    out.write(header_buf, LogFileHeader::HEADER_SIZE);
    out.close();
    log_file_header_ = header;
    next_lsn_.store(0);
    persistent_lsn_.store(INVALID_LSN);
  } else {
    log_file_.open(log_file_name_, std::ios::in | std::ios::out | std::ios::binary);
    if (!log_file_.is_open()) {
      NJUDB_THROW(NJUDB_FILE_OPEN_ERROR, fmt::format("Cannot open log file: {}", log_file_name_));
    }
    char header_buf[LogFileHeader::HEADER_SIZE];
    log_file_.read(header_buf, LogFileHeader::HEADER_SIZE);
    if (log_file_.gcount() != static_cast<std::streamsize>(LogFileHeader::HEADER_SIZE)) {
      NJUDB_THROW(NJUDB_LOG_INVALID_HEADER, fmt::format("Log file header truncated: {}", log_file_name_));
    }
    log_file_header_ = LogFileHeader::DeserializeFrom(header_buf);
    log_file_.clear();
    log_file_.seekp(0, std::ios::end);
    // 从已有文件的最后一条记录之后继续分配 LSN
    if (log_file_header_.last_lsn_ == INVALID_LSN) {
      next_lsn_.store(0);
      persistent_lsn_.store(INVALID_LSN);
    } else {
      next_lsn_.store(log_file_header_.last_lsn_ + 1);
      persistent_lsn_.store(log_file_header_.last_lsn_);
    }
  }

  if (!log_file_.is_open()) {
    log_file_.open(log_file_name_, std::ios::in | std::ios::out | std::ios::binary);
    if (!log_file_.is_open()) {
      NJUDB_THROW(NJUDB_FILE_OPEN_ERROR, fmt::format("Cannot open log file: {}", log_file_name_));
    }
  }
  log_file_.seekp(0, std::ios::end);
}

//===--------------------------------------------------------------------===//
// Append Operations
//===--------------------------------------------------------------------===//

auto LogManager::AppendLogRecord(LogRecord &log_record) -> lsn_t {
  const size_t record_size = log_record.GetSize();
  if (record_size > log_buffer_size_) {
    // 单条记录比缓冲区还大：直接拒绝，且不能消耗 LSN
    NJUDB_THROW(NJUDB_LOG_INVALID_RECORD,
        fmt::format("Log record size {} exceeds log buffer size {}", record_size, log_buffer_size_));
  }

  while (true) {
    std::unique_lock<std::mutex> lock(latch_);
    if (log_buffer_offset_ + record_size > log_buffer_size_) {
      // 当前缓冲区放不下：先刷盘腾空活动缓冲区，再重新尝试
      lock.unlock();
      FlushLog();
      continue;
    }
    // LSN 分配与记录写入必须在同一临界区，保证文件顺序与 LSN 顺序一致
    const lsn_t lsn = next_lsn_.fetch_add(1);
    log_record.SetLSN(lsn);
    const size_t written = log_record.SerializeTo(log_buffer_ + log_buffer_offset_);
    NJUDB_ASSERT(written == record_size, "Serialized log record size mismatch");
    log_buffer_offset_ += written;
    log_buffer_max_lsn_ = lsn;
    return lsn;
  }
}

//===--------------------------------------------------------------------===//
// Flush Operations
//===--------------------------------------------------------------------===//

void LogManager::FlushLog() {
  std::lock_guard<std::mutex> flush_guard(flush_latch_);

  size_t batch_size    = 0;
  lsn_t  batch_max_lsn = INVALID_LSN;
  {
    std::lock_guard<std::mutex> guard(latch_);
    if (log_buffer_offset_ == 0) {
      return;
    }
    // 交换双缓冲：先拷贝活动缓冲区再释放 latch_，其他事务可以继续追加
    std::memcpy(flush_buffer_, log_buffer_, log_buffer_offset_);
    batch_size             = log_buffer_offset_;
    batch_max_lsn          = log_buffer_max_lsn_;
    log_buffer_offset_     = 0;
    log_buffer_max_lsn_    = INVALID_LSN;
  }

  WriteToLogFile(flush_buffer_, batch_size, batch_max_lsn);
  // 只有文件写入并 fsync 成功后，持久化边界才能推进
  persistent_lsn_.store(batch_max_lsn);
}

void LogManager::FlushLogUpTo(lsn_t lsn) {
  if (lsn == INVALID_LSN) {
    return;
  }
  if (lsn >= next_lsn_.load()) {
    NJUDB_THROW(NJUDB_LOG_INVALID_RECORD,
        fmt::format("Cannot flush log up to unassigned LSN {}", lsn));
  }
  while (persistent_lsn_.load() < lsn) {
    FlushLog();
  }
}

void LogManager::WriteToLogFile(const char* buffer, size_t size, lsn_t batch_max_lsn) {
  if (size == 0) {
    return;
  }

  // 统计本批次记录数，并记录第一条记录的 LSN
  size_t batch_records = 0;
  lsn_t  batch_first   = INVALID_LSN;
  size_t offset        = 0;
  while (offset + sizeof(lsn_t) + sizeof(uint32_t) <= size) {
    lsn_t    record_lsn  = INVALID_LSN;
    uint32_t record_size = 0;
    std::memcpy(&record_lsn, buffer + offset, sizeof(record_lsn));
    std::memcpy(&record_size, buffer + offset + sizeof(lsn_t), sizeof(record_size));
    if (record_size < LogRecord::MIN_RECORD_SIZE || record_size > LogRecord::MAX_RECORD_SIZE ||
        offset + record_size > size) {
      break;
    }
    if (batch_first == INVALID_LSN) {
      batch_first = record_lsn;
    }
    ++batch_records;
    offset += record_size;
  }

  // 追加数据到文件末尾
  log_file_.seekp(0, std::ios::end);
  log_file_.write(buffer, static_cast<std::streamsize>(size));
  if (log_file_.fail()) {
    NJUDB_THROW(NJUDB_FILE_WRITE_ERROR, "Failed to append log records: " + log_file_name_);
  }

  // 更新文件头（保留 master record）
  if (log_file_header_.last_lsn_ == INVALID_LSN && batch_first != INVALID_LSN) {
    log_file_header_.first_lsn_ = batch_first;
  }
  log_file_header_.last_lsn_ = batch_max_lsn;
  log_file_header_.num_records_ += static_cast<uint32_t>(batch_records);

  char header_buf[LogFileHeader::HEADER_SIZE];
  log_file_header_.SerializeTo(header_buf);
  log_file_.seekp(0, std::ios::beg);
  log_file_.write(header_buf, LogFileHeader::HEADER_SIZE);
  if (log_file_.fail()) {
    NJUDB_THROW(NJUDB_FILE_WRITE_ERROR, "Failed to update log file header: " + log_file_name_);
  }
  log_file_.seekp(0, std::ios::end);

  SyncLogFile();
}

void LogManager::SyncLogFile() {
    log_file_.flush();
    if (log_file_.fail()) {
        NJUDB_THROW(NJUDB_FILE_WRITE_ERROR, "Failed to flush log file: " + log_file_name_);
    }

    int fd = ::open(log_file_name_.c_str(), O_RDWR);
    if (fd == -1) {
        NJUDB_THROW(NJUDB_FILE_OPEN_ERROR,
                    fmt::format("Failed to open log file for fsync: {}", std::strerror(errno)));
    }
    if (::fsync(fd) != 0) {
        int sync_errno = errno;
        ::close(fd);
        NJUDB_THROW(NJUDB_FILE_WRITE_ERROR,
                    fmt::format("Failed to fsync log file: {}", std::strerror(sync_errno)));
    }
    ::close(fd);
}

//===--------------------------------------------------------------------===//
// Background Flush Thread
//===--------------------------------------------------------------------===//

void LogManager::StartFlushThread() {
    flush_thread_running_ = true;
    flush_thread_ = std::thread(&LogManager::FlushThreadLoop, this);
}

void LogManager::StopFlushThread() {
    if (flush_thread_running_) {
        flush_thread_running_ = false;
        
        if (flush_thread_.joinable()) {
            flush_thread_.join();
        }
    }
}

void LogManager::FlushThreadLoop() {
    while (flush_thread_running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(FLUSH_INTERVAL_MS));
        FlushLog();
    }
}

//===--------------------------------------------------------------------===//
// Recovery Read Interface
//===--------------------------------------------------------------------===//

auto LogManager::ReadLogRecord(lsn_t lsn) -> LogRecord {
  std::lock_guard<std::mutex> flush_guard(flush_latch_);

  std::ifstream log_in(log_file_name_, std::ios::binary);
  if (!log_in.is_open()) {
    NJUDB_THROW(NJUDB_FILE_OPEN_ERROR, fmt::format("Cannot open log file: {}", log_file_name_));
  }
  log_in.seekg(LogFileHeader::HEADER_SIZE, std::ios::beg);
  if (!log_in) {
    NJUDB_THROW(NJUDB_LOG_INVALID_HEADER, "Log file header missing");
  }

  char header_buf[LogRecord::MIN_RECORD_SIZE];
  while (log_in.read(header_buf, sizeof(header_buf))) {
    lsn_t    record_lsn  = INVALID_LSN;
    uint32_t record_size = 0;
    std::memcpy(&record_lsn, header_buf, sizeof(record_lsn));
    std::memcpy(&record_size, header_buf + sizeof(lsn_t), sizeof(record_size));
    if (record_size < LogRecord::MIN_RECORD_SIZE || record_size > LogRecord::MAX_RECORD_SIZE) {
      break;  // 崩溃留下的不完整/损坏尾部
    }
    std::vector<char> record_buf(record_size);
    std::memcpy(record_buf.data(), header_buf, sizeof(header_buf));
    const auto remaining = static_cast<std::streamsize>(record_size - sizeof(header_buf));
    if (remaining > 0 && !log_in.read(record_buf.data() + sizeof(header_buf), remaining)) {
      break;
    }
    LogRecord record = LogRecord::DeserializeFrom(record_buf.data(), record_buf.size());
    if (record.GetLSN() == lsn) {
      return record;
    }
  }

  NJUDB_THROW(NJUDB_LOG_INVALID_RECORD, fmt::format("Log record with LSN {} not found", lsn));
}

auto LogManager::GetLogRecordsFrom(lsn_t start_lsn) -> std::vector<LogRecord> {
  std::lock_guard<std::mutex> flush_guard(flush_latch_);
  std::vector<LogRecord>      records;

  std::ifstream log_in(log_file_name_, std::ios::binary);
  if (!log_in.is_open()) {
    NJUDB_THROW(NJUDB_FILE_OPEN_ERROR, fmt::format("Cannot open log file: {}", log_file_name_));
  }
  log_in.seekg(LogFileHeader::HEADER_SIZE, std::ios::beg);
  if (!log_in) {
    return records;
  }

  char header_buf[LogRecord::MIN_RECORD_SIZE];
  while (log_in.read(header_buf, sizeof(header_buf))) {
    lsn_t    record_lsn  = INVALID_LSN;
    uint32_t record_size = 0;
    std::memcpy(&record_lsn, header_buf, sizeof(record_lsn));
    std::memcpy(&record_size, header_buf + sizeof(lsn_t), sizeof(record_size));
    if (record_size < LogRecord::MIN_RECORD_SIZE || record_size > LogRecord::MAX_RECORD_SIZE) {
      break;  // 忽略崩溃留下的不完整尾记录
    }
    std::vector<char> record_buf(record_size);
    std::memcpy(record_buf.data(), header_buf, sizeof(header_buf));
    const auto remaining = static_cast<std::streamsize>(record_size - sizeof(header_buf));
    if (remaining > 0 && !log_in.read(record_buf.data() + sizeof(header_buf), remaining)) {
      break;
    }
    LogRecord record = LogRecord::DeserializeFrom(record_buf.data(), record_buf.size());
    if (record.GetLSN() >= start_lsn) {
      records.push_back(std::move(record));
    }
  }
  return records;
}

//===--------------------------------------------------------------------===//
// Master Record (Checkpoint LSN)
//===--------------------------------------------------------------------===//

auto LogManager::GetLastCheckpointLSN() const -> lsn_t {
    // Read log file header to get master record
    std::lock_guard<std::mutex> lock(flush_latch_);
    
    std::ifstream log_in(log_file_name_, std::ios::binary);
    if (!log_in.is_open()) {
        return INVALID_LSN;
    }
    
    // Read header
    char buffer[4096];
    log_in.read(buffer, sizeof(LogFileHeader));
    
    if (log_in.eof() || log_in.fail()) {
        log_in.close();
        return INVALID_LSN;
    }
    
    LogFileHeader header = LogFileHeader::DeserializeFrom(buffer);
    log_in.close();
    
    return header.last_checkpoint_lsn_;
}

void LogManager::UpdateCheckpointLSN(lsn_t checkpoint_lsn) {
    // Update master record in log file header
    std::lock_guard<std::mutex> lock(flush_latch_);
    if (checkpoint_lsn != INVALID_LSN && checkpoint_lsn > persistent_lsn_.load()) {
        NJUDB_THROW(NJUDB_LOG_INVALID_RECORD,
                    fmt::format("Checkpoint LSN {} is not persistent", checkpoint_lsn));
    }
    
    LogFileHeader header = log_file_header_;
    header.last_checkpoint_lsn_ = checkpoint_lsn;
    
    // Write back to beginning of file
    char buffer[4096];
    log_file_.seekp(0, std::ios::beg);
    header.SerializeTo(buffer);
    log_file_.write(buffer, sizeof(LogFileHeader));
    if (log_file_.fail()) {
        NJUDB_THROW(NJUDB_FILE_WRITE_ERROR,
                    "Failed to update checkpoint LSN: " + log_file_name_);
    }
    log_file_.seekp(0, std::ios::end);
    SyncLogFile();
    log_file_header_ = header;
}

}  // namespace njudb
