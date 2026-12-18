#include <rocksdb/db.h>
#include <rocksdb/listener.h>
#include <rocksdb/options.h>
#include <rocksdb/version.h>
#include <rocksdb/write_batch.h>

#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <numeric>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

struct Config {
    std::string path;
    std::string mode = "point";
    size_t threads = 1;
    size_t num = 100000;
    size_t value_size = 1024;
    size_t batch_size = 16;
    size_t write_buffer_size_mib = 256;
    size_t latency_sample_every = 10;
    std::string dump_options;
};

class FlushCounterListener final : public rocksdb::EventListener {
public:
    void OnFlushCompleted(rocksdb::DB*, const rocksdb::FlushJobInfo& info) override {
        flush_count.fetch_add(1, std::memory_order_relaxed);
        std::error_code ec;
        auto sz = std::filesystem::file_size(info.file_path, ec);
        if (!ec) {
            flush_bytes.fetch_add(static_cast<uint64_t>(sz), std::memory_order_relaxed);
        }
    }

    std::atomic<uint64_t> flush_count{0};
    std::atomic<uint64_t> flush_bytes{0};
};

class SimpleBarrier {
public:
    explicit SimpleBarrier(size_t count) : remaining_(count) {}
    void arrive_and_wait() {
        std::unique_lock<std::mutex> lk(mu_);
        if (--remaining_ == 0) {
            cv_.notify_all();
        } else {
            cv_.wait(lk, [this] { return remaining_ == 0; });
        }
    }
private:
    std::mutex mu_;
    std::condition_variable cv_;
    size_t remaining_;
};

double percentile_ms(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    if (sorted.size() == 1) return sorted[0];
    double rank = p * static_cast<double>(sorted.size() - 1);
    size_t lo = static_cast<size_t>(std::floor(rank));
    size_t hi = static_cast<size_t>(std::ceil(rank));
    double frac = rank - static_cast<double>(lo);
    return sorted[lo] + (sorted[hi] - sorted[lo]) * frac;
}

std::string format_key(size_t idx) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08zu", idx);
    return std::string(buf);
}

size_t effective_batch_size(size_t num_keys, size_t writer_threads, size_t requested) {
    size_t per_thread = num_keys / writer_threads;
    size_t remainder = num_keys % writer_threads;
    size_t max_thread_ops = per_thread + (remainder > 0 ? 1 : 0);
    if (max_thread_ops == 0) return requested;
    return std::min(requested, max_thread_ops);
}

}  // namespace

int main(int argc, char** argv) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next_arg = [&](const char* name) -> std::string {
            if (i + 1 >= argc) {
                std::cerr << "Missing value for " << name << "\n";
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--path") cfg.path = next_arg("--path");
        else if (arg == "--mode") cfg.mode = next_arg("--mode");
        else if (arg == "--threads") cfg.threads = std::stoull(next_arg("--threads"));
        else if (arg == "--num") cfg.num = std::stoull(next_arg("--num"));
        else if (arg == "--value-size") cfg.value_size = std::stoull(next_arg("--value-size"));
        else if (arg == "--batch-size") cfg.batch_size = std::stoull(next_arg("--batch-size"));
        else if (arg == "--write-buffer-size-mib") cfg.write_buffer_size_mib = std::stoull(next_arg("--write-buffer-size-mib"));
        else if (arg == "--latency-sample-every") cfg.latency_sample_every = std::stoull(next_arg("--latency-sample-every"));
        else if (arg == "--dump-options") cfg.dump_options = next_arg("--dump-options");
        else {
            std::cerr << "Unknown arg: " << arg << "\n";
            return 2;
        }
    }

    if (cfg.path.empty() || cfg.threads == 0 || cfg.num == 0 || cfg.latency_sample_every == 0 || cfg.write_buffer_size_mib == 0) {
        std::cerr << "Invalid arguments\n";
        return 2;
    }

    auto listener = std::make_shared<FlushCounterListener>();

    rocksdb::Options options;
    options.create_if_missing = true;
    options.disable_auto_compactions = true;
    options.compression = rocksdb::kNoCompression;
    options.write_buffer_size = cfg.write_buffer_size_mib << 20;
    options.max_write_buffer_number = 4;
    options.use_fsync = false;
    options.allow_concurrent_memtable_write = true;
    options.enable_write_thread_adaptive_yield = true;
    options.enable_pipelined_write = false;
    options.listeners.push_back(listener);

    if (!cfg.dump_options.empty()) {
        std::ofstream out(cfg.dump_options);
        out << "rocksdb_version=" << ROCKSDB_MAJOR << "." << ROCKSDB_MINOR << "." << ROCKSDB_PATCH << "\n";
        out << "create_if_missing=" << options.create_if_missing << "\n";
        out << "disable_auto_compactions=" << options.disable_auto_compactions << "\n";
        out << "compression=kNoCompression\n";
        out << "write_buffer_size=" << options.write_buffer_size << "\n";
        out << "max_write_buffer_number=" << options.max_write_buffer_number << "\n";
        out << "use_fsync=" << options.use_fsync << "\n";
        out << "allow_concurrent_memtable_write=" << options.allow_concurrent_memtable_write << "\n";
        out << "enable_write_thread_adaptive_yield=" << options.enable_write_thread_adaptive_yield << "\n";
        out << "enable_pipelined_write=" << options.enable_pipelined_write << "\n";
        out << "write_options.disableWAL=0\n";
        out << "write_options.sync=1\n";
    }

    std::unique_ptr<rocksdb::DB> db;
    rocksdb::Status s = rocksdb::DB::Open(options, cfg.path, &db);
    if (!s.ok()) {
        std::cerr << "DB::Open failed: " << s.ToString() << "\n";
        return 1;
    }
    rocksdb::DB* raw_db = db.get();

    rocksdb::WriteOptions wopts;
    wopts.disableWAL = false;
    wopts.sync = true;

    const std::string val(cfg.value_size, 'x');
    const size_t per_thread = cfg.num / cfg.threads;
    const size_t remainder = cfg.num % cfg.threads;
    const size_t batch_sz = (cfg.mode == "batch")
        ? effective_batch_size(cfg.num, cfg.threads, cfg.batch_size)
        : 1;

    std::vector<std::vector<double>> thread_samples(cfg.threads);
    std::vector<uint64_t> thread_ops(cfg.threads, 0);
    std::vector<uint64_t> thread_batches(cfg.threads, 0);
    SimpleBarrier barrier(cfg.threads + 1);
    std::vector<std::thread> workers;
    workers.reserve(cfg.threads);

    for (size_t t = 0; t < cfg.threads; ++t) {
        workers.emplace_back([&, t]() {
            const size_t my_ops = per_thread + (t < remainder ? 1 : 0);
            const size_t start_idx = t * per_thread + std::min(remainder, t);
            auto& samples = thread_samples[t];
            samples.reserve(my_ops / cfg.latency_sample_every + 8);

            barrier.arrive_and_wait();

            if (cfg.mode == "point") {
                for (size_t i = 0; i < my_ops; ++i) {
                    std::string k = format_key(start_idx + i);
                    bool do_sample = (i % cfg.latency_sample_every) == 0;
                    std::chrono::steady_clock::time_point t0;
                    if (do_sample) t0 = std::chrono::steady_clock::now();
                    rocksdb::Status ws = raw_db->Put(wopts, k, val);
                    if (!ws.ok()) {
                        std::cerr << "Put failed: " << ws.ToString() << "\n";
                        std::abort();
                    }
                    if (do_sample) {
                        auto t1 = std::chrono::steady_clock::now();
                        samples.push_back(std::chrono::duration<double, std::milli>(t1 - t0).count());
                    }
                }
                thread_ops[t] = my_ops;
                thread_batches[t] = my_ops;
            } else {
                size_t next = 0;
                size_t batch_idx = 0;
                while (next < my_ops) {
                    size_t cur = std::min(my_ops - next, batch_sz);
                    rocksdb::WriteBatch wb;
                    for (size_t i = 0; i < cur; ++i) {
                        wb.Put(format_key(start_idx + next + i), val);
                    }
                    bool do_sample = (batch_idx % cfg.latency_sample_every) == 0;
                    std::chrono::steady_clock::time_point t0;
                    if (do_sample) t0 = std::chrono::steady_clock::now();
                    rocksdb::Status ws = raw_db->Write(wopts, &wb);
                    if (!ws.ok()) {
                        std::cerr << "WriteBatch failed: " << ws.ToString() << "\n";
                        std::abort();
                    }
                    if (do_sample) {
                        auto t1 = std::chrono::steady_clock::now();
                        samples.push_back(std::chrono::duration<double, std::milli>(t1 - t0).count());
                    }
                    next += cur;
                    ++batch_idx;
                }
                thread_ops[t] = my_ops;
                thread_batches[t] = batch_idx;
            }
        });
    }

    barrier.arrive_and_wait();
    auto t_start = std::chrono::steady_clock::now();
    for (auto& w : workers) w.join();
    auto t_end = std::chrono::steady_clock::now();

    double elapsed_ms = std::chrono::duration<double, std::milli>(t_end - t_start).count();
    double elapsed_s = elapsed_ms / 1000.0;

    uint64_t total_ops = std::accumulate(thread_ops.begin(), thread_ops.end(), uint64_t{0});
    uint64_t total_batches = std::accumulate(thread_batches.begin(), thread_batches.end(), uint64_t{0});

    std::vector<double> all_samples;
    for (const auto& v : thread_samples) {
        all_samples.insert(all_samples.end(), v.begin(), v.end());
    }
    std::sort(all_samples.begin(), all_samples.end());
    double sum_ms = std::accumulate(all_samples.begin(), all_samples.end(), 0.0);
    double avg_ms = all_samples.empty() ? 0.0 : sum_ms / static_cast<double>(all_samples.size());
    double min_ms = all_samples.empty() ? 0.0 : all_samples.front();
    double max_ms = all_samples.empty() ? 0.0 : all_samples.back();
    double p50_ms = percentile_ms(all_samples, 0.50);
    double p95_ms = percentile_ms(all_samples, 0.95);
    double p99_ms = percentile_ms(all_samples, 0.99);
    double p999_ms = percentile_ms(all_samples, 0.999);
    uint64_t unit_count = (cfg.mode == "point") ? total_ops : total_batches;
    uint64_t unsampled = unit_count > all_samples.size() ? unit_count - all_samples.size() : 0;

    struct rusage ru{};
    getrusage(RUSAGE_SELF, &ru);
    double cpu_user_ms = static_cast<double>(ru.ru_utime.tv_sec) * 1000.0 +
                         static_cast<double>(ru.ru_utime.tv_usec) / 1000.0;
    double cpu_sys_ms = static_cast<double>(ru.ru_stime.tv_sec) * 1000.0 +
                        static_cast<double>(ru.ru_stime.tv_usec) / 1000.0;

    rocksdb::Status cs = db->Close();
    db.reset();
    if (!cs.ok()) {
        std::cerr << "DB::Close failed: " << cs.ToString() << "\n";
        return 1;
    }

    uint64_t flushes = listener->flush_count.load(std::memory_order_relaxed);
    uint64_t fbytes = listener->flush_bytes.load(std::memory_order_relaxed);

    std::ostringstream ver;
    ver << ROCKSDB_MAJOR << "." << ROCKSDB_MINOR << "." << ROCKSDB_PATCH;

    std::cout << std::fixed << std::setprecision(6)
              << "{\n"
              << "  \"schema\": \"rocksdb-bench.v2\",\n"
              << "  \"engine\": \"rocksdb\",\n"
              << "  \"rocksdb_version\": \"" << ver.str() << "\",\n"
              << "  \"params\": {\n"
              << "    \"mode\": \"" << cfg.mode << "\",\n"
              << "    \"num\": " << cfg.num << ",\n"
              << "    \"threads\": " << cfg.threads << ",\n"
              << "    \"value_size\": " << cfg.value_size << ",\n"
              << "    \"batch_size\": " << batch_sz << ",\n"
              << "    \"write_buffer_size_mib\": " << cfg.write_buffer_size_mib << ",\n"
              << "    \"latency_sample_every\": " << cfg.latency_sample_every << ",\n"
              << "    \"wal_runtime_counters_available\": false\n"
              << "  },\n"
              << "  \"latency\": {\n"
              << "    \"sample_every\": " << cfg.latency_sample_every << ",\n"
              << "    \"samples\": " << all_samples.size() << ",\n"
              << "    \"unsampled_completed_operations\": " << unsampled << ",\n"
              << "    \"avg_ms\": " << avg_ms << ",\n"
              << "    \"min_ms\": " << min_ms << ",\n"
              << "    \"p50_ms\": " << p50_ms << ",\n"
              << "    \"p95_ms\": " << p95_ms << ",\n"
              << "    \"p99_ms\": " << p99_ms << ",\n"
              << "    \"p999_ms\": " << p999_ms << ",\n"
              << "    \"max_ms\": " << max_ms << "\n"
              << "  },\n"
              << "  \"result\": {\n"
              << "    \"measure_elapsed_ms\": " << elapsed_ms << ",\n"
              << "    \"ops\": " << total_ops << ",\n"
              << "    \"batches\": " << total_batches << ",\n"
              << "    \"ops_per_sec\": " << (static_cast<double>(total_ops) / elapsed_s) << ",\n"
              << "    \"flush_count\": " << flushes << ",\n"
              << "    \"flush_bytes\": " << fbytes << ",\n"
              << "    \"process_cpu_user_ms\": " << cpu_user_ms << ",\n"
              << "    \"process_cpu_system_ms\": " << cpu_sys_ms << ",\n"
              << "    \"voluntary_ctx_switches\": " << ru.ru_nvcsw << ",\n"
              << "    \"involuntary_ctx_switches\": " << ru.ru_nivcsw << "\n"
              << "  }\n"
              << "}\n";
    return 0;
}
