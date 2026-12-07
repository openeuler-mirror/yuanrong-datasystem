#pragma once
#include <cstdint>
#include <atomic>
#include <memory>
#include <string>
#include <vector>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <datasystem/utils/cuda_funcs.h>

namespace datasystem {

enum StatusCode { K_OK = 0, K_NOT_FOUND = 1, K_RUNTIME_ERROR = 2, K_INVALID = 3, K_OUT_OF_RANGE = 4 };

class Status {
public:
    using Code = StatusCode;
    Status() : code_(K_OK) {}
    Status(Code c, const std::string &msg = "") : code_(c), msg_(msg) {}
    bool IsOk() const { return code_ == K_OK; }
    std::string GetMsg() const { return msg_; }
    Code GetCode() const { return code_; }
    std::string ToString() const { return msg_; }
    static Status OK() { return Status(); }
    static Status NotFound(const std::string &msg = "") { return Status(K_NOT_FOUND, msg); }
    static Status Error(const std::string &msg = "") { return Status(K_RUNTIME_ERROR, msg); }
    static Status OutOfRange(const std::string &msg = "") { return Status(K_OUT_OF_RANGE, msg); }
private:
    Code code_;
    std::string msg_;
};

enum class WriteMode {
    NONE_L2_CACHE = 0,
    NONE_L2_CACHE_EVICT = 1,
};

struct SetParam {
    WriteMode writeMode = WriteMode::NONE_L2_CACHE;
    uint32_t ttlSecond = 0;
};

// Mirrors PR #2732 KVClient::Append parameters.
struct AppendParam {
    WriteMode writeMode = WriteMode::NONE_L2_CACHE;  // only NONE_L2_CACHE / NONE_L2_CACHE_EVICT
    uint32_t ttlSecond = 0;
    bool isUpdateTtl = false;
    uint32_t initialCapacityBytes = 0;  // initial allocation for a new key, 0 = default policy
    uint64_t maxTotalSizeBytes = 0;     // cumulative cap, 0 = built-in default
};

class StringView {
public:
    StringView() : data_(""), size_(0) {}
    StringView(const std::string &s) : data_(s.data()), size_(s.size()) {}
    StringView(const char *d, size_t s) : data_(d), size_(s) {}
    const char *data() const { return data_; }
    size_t size() const { return size_; }
private:
    const char *data_;
    size_t size_;
};

template <typename T>
class Optional {
public:
    Optional() : has_(false) {}
    Optional(const T &v) : has_(true), val_(v) {}
    explicit operator bool() const { return has_; }
    T& operator*() { return val_; }
    const T& operator*() const { return val_; }
    T* operator->() { return &val_; }
    const T* operator->() const { return &val_; }
private:
    bool has_;
    T val_;
};

class Buffer {
public:
    Buffer() : size_(0) {}
    Buffer(std::string key, uint64_t size) : data_(size, '\0'), size_(size), key_(std::move(key)) {}
    Status MemoryCopy(const char *data, uint64_t size) {
        data_.assign(data, size);
        size_ = size;
        return Status::OK();
    }
    // In-place suffix append for the stub KVClient::Append path.
    void Append(const char *data, uint64_t size) {
        data_.append(data, size);
        size_ += size;
    }
    int64_t GetSize() const { return static_cast<int64_t>(size_); }
    const void *ImmutableData() const { return data_.data(); }
    void *MutableData() { return data_.data(); }
    const std::string &Key() const { return key_; }
    void RLatch() {}
    void UnRLatch() {}
private:
    std::string data_;
    uint64_t size_;
    std::string key_;
};

class ReadOnlyBuffer {
public:
    const char *ImmutableData() const { return ""; }
    int64_t GetSize() const { return 0; }
    void RLatch() {}
    void UnRLatch() {}
};

class KVClient {
public:
    KVClient() = default;
    Status Init() { return Status::OK(); }
    // Set-created key space: stores the value and records the key as
    // Set-created. A later Append on this key returns K_INVALID (the real
    // client keeps Set and Append key spaces mutually exclusive).
    Status Set(const std::string &key, const StringView &value, const SetParam & = SetParam()) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (appendCreatedKeys_.count(key) > 0) {
            return Status(K_INVALID, "Set on append-created key " + key);
        }
        Buffer buf(key, 0);
        buf.MemoryCopy(value.data(), value.size());
        values_[key] = std::move(buf);
        setCreatedKeys_.insert(key);
        return Status::OK();
    }
    Status Set(const std::shared_ptr<Buffer> &buffer) {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string &key = buffer->Key();
        if (appendCreatedKeys_.count(key) > 0) {
            return Status(K_INVALID, "Set on append-created key " + key);
        }
        values_[key] = *buffer;
        setCreatedKeys_.insert(key);
        return Status::OK();
    }
    Status Get(const std::string &key, Optional<Buffer> &opt) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = values_.find(key);
        if (it == values_.end()) return Status::NotFound();
        opt = it->second;
        return Status::OK();
    }
    Status Get(const std::vector<std::string> &keys, std::vector<Optional<Buffer>> &results) {
        results.resize(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) (void)Get(keys[i], results[i]);
        return Status::OK();
    }
    Status Exist(const std::vector<std::string> &keys, std::vector<bool> &exists) {
        exists.assign(keys.size(), true);
        return Status::OK();
    }
    Status Create(const std::string &key, uint64_t size, const SetParam &, std::shared_ptr<Buffer> &buf) {
        buf = std::make_shared<Buffer>(key, size);
        return Status::OK();
    }
    Status MCreate(const std::vector<std::string> &keys, const std::vector<uint64_t> &sizes, const SetParam &,
                   std::vector<std::shared_ptr<Buffer>> &bufs) {
        bufs.clear();
        for (size_t i = 0; i < keys.size(); ++i) bufs.push_back(std::make_shared<Buffer>(keys[i], sizes[i]));
        return Status::OK();
    }
    Status MSet(const std::vector<std::shared_ptr<Buffer>> &buffers) {
        for (const auto &buffer : buffers) Set(buffer);
        return Status::OK();
    }
    // Append-created key space: the first Append creates the key, any client
    // may keep appending. Set on an append-created key returns K_INVALID.
    // Appending past maxTotalSizeBytes (0 = built-in 256 GiB cap) returns
    // K_OUT_OF_RANGE. Get returns the accumulated value.
    Status Append(const std::string &key, const StringView &suffix, const AppendParam &param) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (setCreatedKeys_.count(key) > 0) {
            return Status(K_INVALID, "Append on set-created key " + key);
        }
        static constexpr uint64_t kDefaultMaxTotalSizeBytes = 256ULL * 1024 * 1024 * 1024;
        const uint64_t limit = param.maxTotalSizeBytes > 0 ? param.maxTotalSizeBytes : kDefaultMaxTotalSizeBytes;
        auto it = values_.find(key);
        const uint64_t current = (it != values_.end()) ? static_cast<uint64_t>(it->second.GetSize()) : 0;
        if (current + suffix.size() > limit) {
            return Status::OutOfRange("Append exceeds max_total_size_bytes on key " + key);
        }
        if (it == values_.end()) {
            it = values_.emplace(key, Buffer(key, 0)).first;
            appendCreatedKeys_.insert(key);
        }
        it->second.Append(suffix.data(), suffix.size());
        return Status::OK();
    }
    Status Del(const std::vector<std::string> &) { return Status::OK(); }
    Status Del(const std::string &key) {
        std::lock_guard<std::mutex> lock(mutex_);
        values_.erase(key);
        setCreatedKeys_.erase(key);
        appendCreatedKeys_.erase(key);
        ++deletedKeys;
        return Status::OK();
    }
    inline static int deletedKeys = 0;
    static void RegisterCudaFuncs(const CudaFuncs &funcs) { callbacks = funcs; ++registrations; }
    Status DsCudaMemcpyAsync(void *dst, const void *src, size_t size, DsCudaMemcpyKind kind, void *stream) {
        if (!callbacks.memcpyAsync) return Status::Error("callback not registered");
        ++dsCopies;
        if (splitCopies) {
            const size_t first = size / 2;
            int rc = callbacks.memcpyAsync(dst, src, first, kind, stream);
            if (rc == 0) rc = callbacks.memcpyAsync(static_cast<char *>(dst) + first,
                static_cast<const char *>(src) + first, size - first, kind, stream);
            return rc == 0 ? Status::OK() : Status::Error("injected fragment failure");
        }
        const int rc = callbacks.memcpyAsync(dst, src, size, kind, stream);
        return rc == 0 ? Status::OK() : Status::Error("injected CUDA failure");
    }
    inline static CudaFuncs callbacks;
    inline static int registrations = 0;
    inline static std::atomic<int> dsCopies{0};
    inline static bool splitCopies = false;
private:
    std::mutex mutex_;
    std::unordered_map<std::string, Buffer> values_;
    // Track which API created each stored key so the Set / Append key spaces
    // stay mutually exclusive, mirroring the real KVClient semantics.
    std::unordered_set<std::string> setCreatedKeys_;
    std::unordered_set<std::string> appendCreatedKeys_;
};

struct ConnectOptions {};
struct ServiceDiscoveryOptions {};
class ServiceDiscovery {
public:
    ServiceDiscovery(const ServiceDiscoveryOptions &) {}
    Status Init() { return Status::OK(); }
};

}  // namespace datasystem
