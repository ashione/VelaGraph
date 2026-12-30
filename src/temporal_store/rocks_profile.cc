// Read only the public thread-local contexts of the version bound by Cargo.
// No C++ type, borrowed buffer or exception crosses this C ABI.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <rocksdb/iostats_context.h>
#include <rocksdb/perf_context.h>
#include <rocksdb/version.h>

static_assert(ROCKSDB_VERSION_INT == ROCKSDB_MAKE_VERSION_INT(11, 8, 1),
              "rocksdb-profile requires RocksDB 11.8.1");
namespace db = ROCKSDB_NAMESPACE;

// Return the previous level. A zero argument queries it without changing it.
// Zero as a result indicates that profiling cannot be enabled safely.
extern "C" std::uint8_t vg_rocks_profile_level(std::uint8_t level) noexcept {
  try {
    static const bool compatible = db::GetRocksVersionAsString(true) == "11.8.1";
    if (!compatible || level >= db::kOutOfBounds) {
      return 0;
    }
    const auto previous = db::GetPerfLevel();
    if (previous <= db::kUninitialized || previous >= db::kOutOfBounds) {
      return 0;
    }
    if (level != 0) {
      db::SetPerfLevel(static_cast<db::PerfLevel>(level));
    }
    return previous;
  } catch (...) {
    return 0;
  }
}

extern "C" std::uint8_t vg_rocks_profile_snapshot(std::uint64_t* out,
                                                   std::size_t len) noexcept {
  try {
    if (!out || vg_rocks_profile_level(0) != db::kEnableTime) {
      return 0;
    }
    const auto* p = db::get_perf_context();
    const auto* io = db::get_iostats_context();
    if (!p || !io || io->disable_iostats) {
      return 0;
    }
    const std::uint64_t values[] = {
        p->write_wal_time,
        p->write_thread_wait_nanos,
        p->write_memtable_time,
        p->write_delay_time,
        p->write_scheduling_flushes_compactions_time,
        p->write_pre_and_post_process_time,
        p->db_mutex_lock_nanos,
        p->db_condition_wait_nanos,
        io->write_nanos,
        io->fsync_nanos,
        io->prepare_write_nanos,
        io->range_sync_nanos,
        io->allocate_nanos,
        io->open_nanos,
        io->read_nanos,
        io->bytes_written,
        io->bytes_read,
        io->cpu_write_nanos,
    };
    if (len != sizeof(values) / sizeof(values[0])) {
      return 0;
    }
    std::copy_n(values, len, out);
    return 1;
  } catch (...) {
    return 0;
  }
}
