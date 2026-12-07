#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

struct PeerNotifySkipCounts {
    uint64_t cooldown = 0;
    uint64_t recoveryProbe = 0;
};

// Optional append-relay fields carried on top of the legacy Notify payload
// (docs/append-flow-design.md §3.1/§4). Filled by the writer's set-notify
// (appendKey/suffixSize/participants/aggregatorId) and by the reader's
// append_done echo (hasOk/ok; absent = success). All-empty means "legacy
// notify": neither implementation serializes anything, so old peers see no
// change.
struct NotifyFields {
    std::string appendKey;       // relay target keyB
    uint64_t suffixSize = 0;     // per-reader suffix bytes S
    uint32_t participants = 0;   // readers notified this round
    bool hasOk = false;          // echo result only; unset = success
    bool ok = false;             // meaningful only when hasOk
    // This round's rotating judge (hybrid mode): instance id of the ONE
    // aggregator the writer assigned for the key. Presence is explicit
    // (hasAggregatorId) — instance_id 0 is a legal assignment (gen-config
    // numbers ids from 0), so the value alone cannot double as the sentinel.
    // Unset = static role deployment (echo targets come from the local
    // config instead).
    bool hasAggregatorId = false;  // judge assignment present on the wire
    uint32_t aggregatorId = 0;     // meaningful only when hasAggregatorId
};

// PeerControlClient: sends Notify + Stop RPCs to peer kvtest instances.
//
// The httplib implementation (cmake mode) serializes the structured payload to
// the legacy JSON body and POSTs /notify, /stop. The brpc implementation
// (KVTEST_USE_BRPC, bazel mode) fills the typed kvtest_control proto messages
// and calls KvtestControl::Stub over a brpc::Channel. Both carry the same
// structured fields so the notify protocol semantics are identical across
// build systems; only the wire transport differs.
//
// Threading: Notify may be called concurrently from a thread pool; impls must
// be thread-safe. Notify is fire-and-forget (errors logged, never thrown).
class PeerControlClient {
public:
    virtual ~PeerControlClient() = default;

    // Notify a peer. action="warmup_done" targets the cache warmup path; an
    // empty action takes the normal notify_pipeline path; action="append_done"
    // carries a reader echo to the aggregator. version (0 = none) carries the
    // wall-clock version stamp for cache update broadcasts. extra carries the
    // optional append-relay fields (empty = legacy notify).
    // Returns true when the peer acknowledged the notify RPC.
    virtual bool Notify(const std::string &host, int port, const std::string &action,
                        int sender, const std::vector<std::string> &keys, uint64_t size,
                        uint64_t version, const NotifyFields &extra = NotifyFields()) = 0;

    // Ordinary notifications skipped after a peer failure, counted per target.
    virtual PeerNotifySkipCounts GetNotifySkipCounts() const = 0;

    // Peer addresses ("host:port", http:// prefix stripped — same form the
    // notify targets parse to) currently INSIDE a failure-cooldown window.
    // The httplib impl has no cooldown and returns empty. Writers use this to
    // skip cooling peers when sampling the append relay's readers/judge: a
    // notify to them is dropped at the sender anyway, and a still-counted but
    // unreachable reader keeps the barrier from ever reaching participants
    // (every key then waits out the full timeout). A peer whose cooldown has
    // EXPIRED is not listed — it stays selectable, and the notification to it
    // doubles as the recovery probe, so a recovered pod rejoins the rotation
    // on its own (docs/append-flow-design.md §8).
    virtual std::vector<std::string> CoolingPeers() const { return {}; }

    // Stop a peer (graceful). Returns true on success.
    virtual bool Stop(const std::string &host, int port) = 0;
};

// Build the peer control client selected by the build system:
//   KVTEST_USE_BRPC -> brpc channel + KvtestControl::Stub
//   otherwise       -> httplib::Client (legacy /notify, /stop)
std::unique_ptr<PeerControlClient> MakePeerControlClient();
