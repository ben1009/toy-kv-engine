#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/resource.h>
#include <thread>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/version.h"
#include "rocksdb/write_batch.h"

namespace {

using Clock = std::chrono::steady_clock;

struct CpuTimesMs {
    double user_ms;
    double system_ms;
};

CpuTimesMs process_cpu_times_ms() {
    struct rusage ru {};
    if (getrusage(RUSAGE_SELF, &ru) != 0) {
        return {0.0, 0.0};
    }
    double u = static_cast<double>(ru.ru_utime.tv_sec) * 1000.0 +
               static_cast<double>(ru.ru_utime.tv_usec) / 1000.0;
    double s = static_cast<double>(ru.ru_stime.tv_sec) * 1000.0 +
               static_cast<double>(ru.ru_stime.tv_usec) / 1000.0;
    return {u, s};
}

double percentile_latency_ms(const std::vector<uint64_t>& sorted_ns, double p) {
    size_t idx = static_cast<size_t>(
        std::llround(static_cast<double>(sorted_ns.size() - 1) * p));
    if (idx >= sorted_ns.size()) {
        idx = sorted_ns.size() - 1;
    }
    return static_cast<double>(sorted_ns[idx]) / 1'000'000.0;
}

struct LatencyStats {
    size_t sample_every = 0;
    uint64_t samples = 0;
    uint64_t unsampled_completed_operations = 0;
    bool has_stats = false;
    double avg_ms = 0.0;
    double min_ms = 0.0;
    double p50_ms = 0.0;
    double p95_ms = 0.0;
    double p99_ms = 0.0;
    double p999_ms = 0.0;
    double max_ms = 0.0;
};

LatencyStats compute_latency_stats(size_t sample_every,
                                   uint64_t completed_ops,
                                   std::vector<uint64_t> samples_ns) {
    LatencyStats st;
    st.sample_every = sample_every;
    if (samples_ns.empty()) {
        st.samples = 0;
        st.unsampled_completed_operations = completed_ops;
        st.has_stats = false;
        return st;
    }
    std::sort(samples_ns.begin(), samples_ns.end());
    __int128 sum = 0;
    for (uint64_t v : samples_ns) {
        sum += static_cast<__int128>(v);
    }
    st.has_stats = true;
    st.samples = static_cast<uint64_t>(samples_ns.size());
    st.unsampled_completed_operations =
        completed_ops > st.samples ? (completed_ops - st.samples) : 0;
    st.avg_ms =
        (static_cast<double>(sum) / static_cast<double>(samples_ns.size())) /
        1'000'000.0;
    st.min_ms = static_cast<double>(samples_ns.front()) / 1'000'000.0;
    st.p50_ms = percentile_latency_ms(samples_ns, 0.50);
    st.p95_ms = percentile_latency_ms(samples_ns, 0.95);
    st.p99_ms = percentile_latency_ms(samples_ns, 0.99);
    st.p999_ms = percentile_latency_ms(samples_ns, 0.999);
    st.max_ms = static_cast<double>(samples_ns.back()) / 1'000'000.0;
    return st;
}

struct Config {
    std::string mode;
    std::string path;
    size_t threads = 1;
    size_t value_size = 1024;
    uint64_t warmup_secs = 2;
    uint64_t measurement_secs = 10;
    size_t batch_size = 64;
    size_t num = 768000;
    size_t latency_sample_every = 10;
    bool pipelined_write = false;
    size_t write_buffer_size = 512ULL * 1024ULL * 1024ULL;
    int max_write_buffer_number = 8;
};

Config parse_args(int argc, char** argv) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto need_val = [&](const std::string& flag) -> std::string {
            if (i + 1 >= argc) {
                throw std::runtime_error("Missing value for " + flag);
            }
            return std::string(argv[++i]);
        };
        if (arg == "--mode") {
            cfg.mode = need_val(arg);
        } else if (arg == "--path") {
            cfg.path = need_val(arg);
        } else if (arg == "--threads") {
            cfg.threads = std::stoull(need_val(arg));
        } else if (arg == "--value-size") {
            cfg.value_size = std::stoull(need_val(arg));
        } else if (arg == "--warmup-secs") {
            cfg.warmup_secs = std::stoull(need_val(arg));
        } else if (arg == "--measurement-secs") {
            cfg.measurement_secs = std::stoull(need_val(arg));
        } else if (arg == "--batch-size") {
            cfg.batch_size = std::stoull(need_val(arg));
        } else if (arg == "--num") {
            cfg.num = std::stoull(need_val(arg));
        } else if (arg == "--latency-sample-every") {
            cfg.latency_sample_every = std::stoull(need_val(arg));
        } else if (arg == "--pipelined-write") {
            cfg.pipelined_write = true;
        } else if (arg == "--write-buffer-size") {
            cfg.write_buffer_size = std::stoull(need_val(arg));
        } else if (arg == "--max-write-buffer-number") {
            cfg.max_write_buffer_number = std::stoi(need_val(arg));
        } else {
            throw std::runtime_error("Unknown argument: " + arg);
        }
    }
    if (cfg.mode != "point" && cfg.mode != "batch") {
        throw std::runtime_error("--mode must be 'point' or 'batch'");
    }
    if (cfg.path.empty()) {
        throw std::runtime_error("--path is required");
    }
    if (cfg.threads == 0) {
        throw std::runtime_error("--threads must be >= 1");
    }
    return cfg;
}

std::string json_escape(const std::string& s) {
    std::ostringstream oss;
    for (unsigned char c : s) {
        switch (c) {
            case '"': oss << "\\\""; break;
            case '\\': oss << "\\\\"; break;
            case '\b': oss << "\\b"; break;
            case '\f': oss << "\\f"; break;
            case '\n': oss << "\\n"; break;
            case '\r': oss << "\\r"; break;
            case '\t': oss << "\\t"; break;
            default:
                if (c < 0x20) {
                    oss << "\\u" << std::hex << std::setw(4) << std::setfill('0')
                        << static_cast<int>(c) << std::dec;
                } else {
                    oss << static_cast<char>(c);
                }
        }
    }
    return oss.str();
}

void print_json_output(const Config& cfg,
                       double measure_elapsed_ms,
                       bool has_drain,
                       double drain_elapsed_ms,
                       uint64_t ops,
                       uint64_t ops_total_incl_drain,
                       double ops_per_sec,
                       double cpu_user_ms,
                       double cpu_system_ms,
                       const LatencyStats& lat) {
    std::ostringstream ver;
    ver << ROCKSDB_MAJOR << "." << ROCKSDB_MINOR << "." << ROCKSDB_PATCH;
    std::cout << std::setprecision(12);
    std::cout << "[\n  {\n";
    std::cout << "    \"workload\": \"" << (cfg.mode == "point" ? "wal_async_point" : "wal_batch_concurrent") << "\",\n";
    std::cout << "    \"record\": {\n";
    std::cout << "      \"result\": {\n";
    std::cout << "        \"measure_elapsed_ms\": " << measure_elapsed_ms << ",\n";
    if (has_drain) {
        std::cout << "        \"drain_elapsed_ms\": " << drain_elapsed_ms << ",\n";
        std::cout << "        \"ops_total_including_drain\": " << ops_total_incl_drain << ",\n";
        std::cout << "        \"ops_finished_in_drain\": " << (ops_total_incl_drain - ops) << ",\n";
        std::cout << "        \"timed_steady\": true,\n";
    }
    std::cout << "        \"ops\": " << ops << ",\n";
    std::cout << "        \"ops_per_sec\": " << ops_per_sec << ",\n";
    std::cout << "        \"process_cpu_user_ms\": " << cpu_user_ms << ",\n";
    std::cout << "        \"process_cpu_system_ms\": " << cpu_system_ms << ",\n";
    std::cout << "        \"effective_options\": {\n";
    std::cout << "          \"engine\": \"rocksdb\",\n";
    std::cout << "          \"rocksdb_version\": \"" << ver.str() << "\",\n";
    std::cout << "          \"driver\": \"cpp20_native\",\n";
    std::cout << "          \"write_buffer_size\": " << cfg.write_buffer_size << ",\n";
    std::cout << "          \"max_write_buffer_number\": " << cfg.max_write_buffer_number << ",\n";
    std::cout << "          \"disable_auto_compactions\": true,\n";
    std::cout << "          \"compression\": \"none\",\n";
    std::cout << "          \"allow_concurrent_memtable_write\": true,\n";
    std::cout << "          \"enable_write_thread_adaptive_yield\": true,\n";
    std::cout << "          \"enable_pipelined_write\": " << (cfg.pipelined_write ? "true" : "false") << ",\n";
    std::cout << "          \"use_fsync\": false,\n";
    std::cout << "          \"disable_wal\": false,\n";
    std::cout << "          \"sync\": true,\n";
    std::cout << "          \"threads\": " << cfg.threads << ",\n";
    std::cout << "          \"path\": \"" << json_escape(cfg.path) << "\"\n";
    std::cout << "        }\n";
    std::cout << "      },\n";
    std::cout << "      \"latency\": {\n";
    std::cout << "        \"sample_every\": " << lat.sample_every << ",\n";
    std::cout << "        \"samples\": " << lat.samples << ",\n";
    std::cout << "        \"unsampled_completed_operations\": " << lat.unsampled_completed_operations << ",\n";
    if (lat.has_stats) {
        std::cout << "        \"avg_ms\": " << lat.avg_ms << ",\n";
        std::cout << "        \"min_ms\": " << lat.min_ms << ",\n";
        std::cout << "        \"p50_ms\": " << lat.p50_ms << ",\n";
        std::cout << "        \"p95_ms\": " << lat.p95_ms << ",\n";
        std::cout << "        \"p99_ms\": " << lat.p99_ms << ",\n";
        std::cout << "        \"p999_ms\": " << lat.p999_ms << ",\n";
        std::cout << "        \"max_ms\": " << lat.max_ms << "\n";
    } else {
        std::cout << "        \"avg_ms\": null,\n";
        std::cout << "        \"min_ms\": null,\n";
        std::cout << "        \"p50_ms\": null,\n";
        std::cout << "        \"p95_ms\": null,\n";
        std::cout << "        \"p99_ms\": null,\n";
        std::cout << "        \"p999_ms\": null,\n";
        std::cout << "        \"max_ms\": null\n";
    }
    std::cout << "      }\n";
    std::cout << "    }\n";
    std::cout << "  }\n]\n";
}

struct PointWorkerResult {
    uint64_t ops_in_window = 0;
    uint64_t ops_total = 0;
    std::vector<uint64_t> samples_ns;
    std::string error;
};

int run_point(const Config& cfg, rocksdb::DB* db, const rocksdb::WriteOptions& write_opts) {
    std::string value(cfg.value_size, 'x');
    rocksdb::Slice val_slice(value);
    std::atomic<uint8_t> phase{0};

    std::vector<PointWorkerResult> results(cfg.threads);
    std::vector<std::thread> workers;
    workers.reserve(cfg.threads);

    for (size_t t = 0; t < cfg.threads; ++t) {
        workers.emplace_back([&, t]() {
            PointWorkerResult& out = results[t];
            uint64_t local_seq = 0;
            char key_buf[32];
            while (phase.load(std::memory_order_acquire) < 2) {
                uint64_t key_id =
                    static_cast<uint64_t>(t) * 1'000'000'000ULL + local_seq;
                ++local_seq;
                int key_len = std::snprintf(key_buf, sizeof(key_buf), "k_%019llu",
                                            static_cast<unsigned long long>(key_id));
                uint8_t started_phase = phase.load(std::memory_order_acquire);
                if (started_phase >= 2) {
                    break;
                }
                bool sample = (started_phase == 1) &&
                              (cfg.latency_sample_every > 0) &&
                              ((key_id % cfg.latency_sample_every) == 0);
                Clock::time_point op_start;
                if (sample) {
                    op_start = Clock::now();
                }
                rocksdb::Status s =
                    db->Put(write_opts, rocksdb::Slice(key_buf, key_len), val_slice);
                if (!s.ok()) {
                    out.error = "RocksDB Put failed: " + s.ToString();
                    return;
                }
                uint8_t finished_phase = phase.load(std::memory_order_acquire);
                if (started_phase == 1) {
                    out.ops_total += 1;
                    if (finished_phase == 1) {
                        out.ops_in_window += 1;
                    }
                    if (sample) {
                        auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                      Clock::now() - op_start)
                                      .count();
                        out.samples_ns.push_back(ns > 0 ? static_cast<uint64_t>(ns) : 0ULL);
                    }
                }
            }
        });
    }

    if (cfg.warmup_secs > 0) {
        std::this_thread::sleep_for(std::chrono::seconds(cfg.warmup_secs));
    }

    CpuTimesMs cpu_start = process_cpu_times_ms();
    Clock::time_point measure_start = Clock::now();
    phase.store(1, std::memory_order_release);

    if (cfg.measurement_secs > 0) {
        std::this_thread::sleep_for(std::chrono::seconds(cfg.measurement_secs));
    }

    phase.store(2, std::memory_order_release);
    Clock::time_point measure_end = Clock::now();
    CpuTimesMs cpu_end = process_cpu_times_ms();

    for (auto& th : workers) {
        th.join();
    }
    Clock::time_point drain_end = Clock::now();

    for (const auto& r : results) {
        if (!r.error.empty()) {
            std::cerr << r.error << "\n";
            return 1;
        }
    }

    uint64_t ops_in_window = 0;
    uint64_t ops_total = 0;
    std::vector<uint64_t> all_samples;
    for (const auto& r : results) {
        ops_in_window += r.ops_in_window;
        ops_total += r.ops_total;
        all_samples.insert(all_samples.end(), r.samples_ns.begin(), r.samples_ns.end());
    }

    double measure_elapsed_ns =
        static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                measure_end - measure_start)
                                .count());
    double measure_elapsed_ms = measure_elapsed_ns / 1'000'000.0;
    double drain_elapsed_ms =
        static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                drain_end - measure_end)
                                .count()) /
        1'000'000.0;
    double ops_per_sec =
        measure_elapsed_ns > 0.0
            ? static_cast<double>(ops_in_window) / (measure_elapsed_ns / 1'000'000'000.0)
            : 0.0;

    LatencyStats lat =
        compute_latency_stats(cfg.latency_sample_every, ops_total, std::move(all_samples));
    print_json_output(cfg,
                      measure_elapsed_ms,
                      true,
                      drain_elapsed_ms,
                      ops_in_window,
                      ops_total,
                      ops_per_sec,
                      std::max(0.0, cpu_end.user_ms - cpu_start.user_ms),
                      std::max(0.0, cpu_end.system_ms - cpu_start.system_ms),
                      lat);
    return 0;
}

struct BatchWorkerResult {
    std::vector<uint64_t> samples_ns;
    uint64_t commits = 0;
    std::string error;
};

int run_batch(const Config& cfg, rocksdb::DB* db, const rocksdb::WriteOptions& write_opts) {
    std::string value(cfg.value_size, 'x');
    rocksdb::Slice val_slice(value);

    size_t per_thread = cfg.num / cfg.threads;
    size_t remainder = cfg.num % cfg.threads;

    std::vector<BatchWorkerResult> results(cfg.threads);
    std::vector<std::thread> workers;
    workers.reserve(cfg.threads);

    CpuTimesMs cpu_start = process_cpu_times_ms();
    Clock::time_point start = Clock::now();

    for (size_t t = 0; t < cfg.threads; ++t) {
        workers.emplace_back([&, t]() {
            BatchWorkerResult& out = results[t];
            size_t thread_ops = per_thread + (t < remainder ? 1 : 0);
            size_t start_idx = t * per_thread + std::min(t, remainder);
            size_t next = 0;
            size_t batch_index = 0;
            char key_buf[32];
            while (next < thread_ops) {
                size_t cur_batch = std::min(thread_ops - next, cfg.batch_size);
                rocksdb::WriteBatch batch;
                for (size_t i = 0; i < cur_batch; ++i) {
                    int key_len = std::snprintf(key_buf, sizeof(key_buf), "key%08zu",
                                                start_idx + next + i);
                    batch.Put(rocksdb::Slice(key_buf, key_len), val_slice);
                }
                bool sample = (cfg.latency_sample_every > 0) &&
                              ((batch_index % cfg.latency_sample_every) == 0);
                Clock::time_point op_start;
                if (sample) {
                    op_start = Clock::now();
                }
                rocksdb::Status s = db->Write(write_opts, &batch);
                if (!s.ok()) {
                    out.error = "RocksDB Write(batch) failed: " + s.ToString();
                    return;
                }
                if (sample) {
                    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                  Clock::now() - op_start)
                                  .count();
                    out.samples_ns.push_back(ns > 0 ? static_cast<uint64_t>(ns) : 0ULL);
                }
                out.commits += 1;
                next += cur_batch;
                batch_index += 1;
            }
        });
    }

    for (auto& th : workers) {
        th.join();
    }
    Clock::time_point end = Clock::now();
    CpuTimesMs cpu_end = process_cpu_times_ms();

    for (const auto& r : results) {
        if (!r.error.empty()) {
            std::cerr << r.error << "\n";
            return 1;
        }
    }

    uint64_t total_commits = 0;
    std::vector<uint64_t> all_samples;
    for (const auto& r : results) {
        total_commits += r.commits;
        all_samples.insert(all_samples.end(), r.samples_ns.begin(), r.samples_ns.end());
    }

    double elapsed_ns =
        static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                end - start)
                                .count());
    double elapsed_ms = elapsed_ns / 1'000'000.0;
    double ops_per_sec =
        elapsed_ns > 0.0
            ? static_cast<double>(cfg.num) / (elapsed_ns / 1'000'000'000.0)
            : 0.0;

    LatencyStats lat = compute_latency_stats(
        cfg.latency_sample_every, total_commits, std::move(all_samples));
    print_json_output(cfg,
                      elapsed_ms,
                      false,
                      0.0,
                      static_cast<uint64_t>(cfg.num),
                      static_cast<uint64_t>(cfg.num),
                      ops_per_sec,
                      std::max(0.0, cpu_end.user_ms - cpu_start.user_ms),
                      std::max(0.0, cpu_end.system_ms - cpu_start.system_ms),
                      lat);
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    try {
        Config cfg = parse_args(argc, argv);

        rocksdb::Options options;
        options.create_if_missing = true;
        options.write_buffer_size = cfg.write_buffer_size;
        options.max_write_buffer_number = cfg.max_write_buffer_number;
        options.disable_auto_compactions = true;
        options.compression = rocksdb::kNoCompression;
        options.allow_concurrent_memtable_write = true;
        options.enable_write_thread_adaptive_yield = true;
        options.enable_pipelined_write = cfg.pipelined_write;
        options.use_fsync = false;

        rocksdb::WriteOptions write_opts;
        write_opts.disableWAL = false;
        write_opts.sync = true;

        std::unique_ptr<rocksdb::DB> db;
        rocksdb::Status s = rocksdb::DB::Open(options, cfg.path, &db);
        if (!s.ok()) {
            std::cerr << "RocksDB DB::Open failed: " << s.ToString() << "\n";
            return 1;
        }

        int rc = (cfg.mode == "point")
                     ? run_point(cfg, db.get(), write_opts)
                     : run_batch(cfg, db.get(), write_opts);

        rocksdb::Status cs = db->Close();
        if (!cs.ok() && !cs.IsAborted()) {
            std::cerr << "RocksDB DB::Close warning: " << cs.ToString() << "\n";
        }
        return rc;
    } catch (const std::exception& ex) {
        std::cerr << "Error: " << ex.what() << "\n";
        return 1;
    }
}
