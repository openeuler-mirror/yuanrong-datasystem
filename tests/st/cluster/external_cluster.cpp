/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/**
 * Description: ExternalCluster means the clusters are started by processes.
 */
#include "cluster/external_cluster.h"

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <ctime>
#include <fstream>
#include <mutex>
#include <thread>
#include <netdb.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>
#include <wait.h>

#include <securec.h>

#include "common.h"
#include "datasystem/cluster/repository/topology_repository_codec.h"
#include "datasystem/cluster/repository/topology_key_helper.h"
#include "datasystem/common/coordinator/coordinator_service_proxy.h"
#include "datasystem/common/coordinator/key_value_entry.h"
#include "datasystem/common/coordinator/static_coordinator_discovery.h"
#include "datasystem/common/rpc/rpc_stub_cache_mgr.h"
#include "datasystem/common/util/file_util.h"
#include "datasystem/common/util/strings_util.h"
#include "datasystem/common/util/net_util.h"
#include "datasystem/common/log/log.h"
#include "datasystem/utils/status.h"
#include "datasystem/common/log/trace.h"
#include "cluster/test_port_allocator.h"

DS_DECLARE_string(unix_domain_socket_dir);
DS_DECLARE_string(cluster_name);

namespace datasystem {
namespace st {
namespace {
constexpr int PORT_LISTEN_POLL_INTERVAL_MS = 10;
constexpr int COORDINATOR_ELECTION_READY_TIMEOUT_SEC = 10;
constexpr int COORDINATOR_ELECTION_PROBE_TIMEOUT_MS = 500;
constexpr int COORDINATOR_ELECTION_POLL_INTERVAL_MS = 50;

std::string BuildCoordinatorAddressList(const std::vector<HostPort> &coordinatorConfigs, size_t firstIndex = 0)
{
    std::string addresses;
    for (size_t offset = 0; offset < coordinatorConfigs.size(); ++offset) {
        const auto index = (firstIndex + offset) % coordinatorConfigs.size();
        if (!addresses.empty()) {
            addresses += ",";
        }
        addresses += coordinatorConfigs[index].ToString();
    }
    return addresses;
}

std::unique_ptr<ICoordinatorServiceProxy> MakeClusterCoordinatorProxy(const std::string &addresses)
{
    // Harness probes must not select credentials for the worker RPCs exercised by the test.
    static RpcStubCacheMgr probeCache;
    auto discovery = std::make_shared<StaticCoordinatorDiscovery>(addresses);
    return std::make_unique<CoordinatorServiceProxyBrpcImpl>(std::move(discovery), probeCache);
}

constexpr char WORKER_BIN_ENV[] = "DATASYSTEM_WORKER_BIN";

std::string ResolveWorkerBinPath()
{
    const char *workerBin = std::getenv(WORKER_BIN_ENV);
    if (workerBin != nullptr && workerBin[0] != '\0') {
        return workerBin;
    }
    return WORKER_BIN_PATH;
}

Status FindReadyCoordinatorLeader(const std::vector<HostPort> &coordinatorConfigs, size_t coordinatorCount,
                                  size_t &leaderIndex)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(COORDINATOR_ELECTION_READY_TIMEOUT_SEC);
    Status lastRc = Status::OK();
    while (std::chrono::steady_clock::now() < deadline) {
        for (size_t i = 0; i < coordinatorCount; ++i) {
            auto proxy = MakeClusterCoordinatorProxy(coordinatorConfigs[i].ToString());
            lastRc = proxy->Init();
            if (lastRc.IsError()) {
                continue;
            }
            std::string coordinatorId;
            lastRc = proxy->GetCoordinatorId(coordinatorId, COORDINATOR_ELECTION_PROBE_TIMEOUT_MS);
            if (lastRc.IsOk()) {
                leaderIndex = i;
                return Status::OK();
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(COORDINATOR_ELECTION_POLL_INTERVAL_MS));
    }
    return Status(K_NOT_READY, "Timed out waiting for Coordinator election leader, last status: " + lastRc.ToString());
}

Status TryConnectTcpPort(const HostPort &addr)
{
    struct addrinfo hints = {};
    hints.ai_family = addr.IsIPv6() ? AF_INET6 : AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST | AI_NUMERICSERV;

    struct addrinfo *rawResult = nullptr;
    auto port = std::to_string(addr.Port());
    auto ret = getaddrinfo(addr.Host().c_str(), port.c_str(), &hints, &rawResult);
    CHECK_FAIL_RETURN_STATUS(ret == 0, K_RUNTIME_ERROR,
                             FormatString("Resolve address %s failed: %s", addr.ToString(), gai_strerror(ret)));
    std::unique_ptr<struct addrinfo, decltype(&freeaddrinfo)> result(rawResult, freeaddrinfo);

    std::string lastErr;
    for (auto *item = result.get(); item != nullptr; item = item->ai_next) {
        auto fd = socket(item->ai_family, item->ai_socktype, item->ai_protocol);
        if (fd < 0) {
            lastErr = FormatString("Socket create failed: %s", StrErr(errno));
            continue;
        }
        auto connRet = connect(fd, item->ai_addr, item->ai_addrlen);
        auto err = errno;
        close(fd);
        if (connRet == 0) {
            return Status::OK();
        }
        lastErr = FormatString("Socket connect failed: %s", StrErr(err));
    }
    RETURN_STATUS(K_NOT_READY, FormatString("Address %s is not listening. %s", addr.ToString(), lastErr));
}
}  // namespace

Status BaseCluster::ExecuteCmd(const std::string &cmd, std::string &result, int *exitCode)
{
    const std::string modifiedCmd = cmd + " 2>&1";
    FILE *ptr = popen(modifiedCmd.c_str(), "r");
    CHECK_FAIL_RETURN_STATUS(ptr != nullptr, StatusCode::K_RUNTIME_ERROR, "Execute cmd:" + cmd + " error.");
    const int masBufLen = 1024;
    char buffer[masBufLen] = { 0 };
    while (fgets(buffer, masBufLen, ptr) != nullptr) {
        result.append(buffer);
        CHECK_FAIL_RETURN_STATUS(memset_s(buffer, masBufLen, 0, masBufLen) == EOK, K_RUNTIME_ERROR,
                                 "Memset failed, execute cmd failed");
    }
    if (exitCode) {
        *exitCode = pclose(ptr);
    } else {
        pclose(ptr);
    }
    return Status::OK();
}

ExternalCluster::ExternalCluster(const ExternalClusterOptions &opt) : opts_(opt)
{
    randomData_ = RandomData(RandomData::GetRandomSeed());
    if (opts_.rootDir.empty()) {
        opts_.rootDir = "./ds";
    }
    if (opts_.socketDir.empty()) {
        const int randomLen = 12;
        opts_.socketDir = "/tmp/" + randomData_.GetRandomString(randomLen);
        FLAGS_unix_domain_socket_dir = opts_.socketDir;
    }
    const int clusterNameLen = 6;
    opts_.clusterName = randomData_.GetRandomString(clusterNameLen);
    FLAGS_cluster_name = opts_.clusterName;
    if (opts_.numWorkers > 0) {
        for (uint32_t i = 0; i < opts_.numWorkers; ++i) {
            workerProcesses_.emplace_back(nullptr);
        }
    }
}

Status ExternalCluster::ShutdownNodes(ClusterNodeType nodeType)
{
    Status rc = Status::OK();
    /* Shutdown worker. */
    if (ClusterNodeType::ALL == nodeType || ClusterNodeType::WORKER == nodeType) {
        ASSIGN_IF_NOT_OK(rc, ShutdownWorkers());
    }
    /* 4th shutdown coordinator. */
    if (ClusterNodeType::ALL == nodeType || ClusterNodeType::COORDINATOR == nodeType) {
        ASSIGN_IF_NOT_OK(rc, ShutdownCoordinators());
    }
    /* 6th shutdown obs. */
    if (ClusterNodeType::ALL == nodeType || ClusterNodeType::OBS == nodeType) {
        ASSIGN_IF_NOT_OK(rc, ShutdownOBSs());
    }
    return rc;
}

Status ExternalCluster::ShutdownWorkers()
{
    if (opts_.skipWorkerPreShutdown) {
        for (uint32_t i = 0; i < opts_.numWorkers; i++) {
            if (workerProcesses_[i] != nullptr && workerProcesses_[i]->IsProcessAlive()) {
                SetInjectAction(ClusterNodeType::WORKER, i, "worker.PreShutDown.skip", "return(K_OK)");
            }
        }
    }
    std::lock_guard<std::mutex> lock(mutex_worker_);
    Status rc = Status::OK();
    if (workerProcesses_.empty()) {
        return rc;
    }
    ThreadPool pool(workerProcesses_.size());
    std::vector<std::future<Status>> futs;
    if (workerForkPid_ > 0) {
        return FinishForkWorkerProcess();
    }
    for (auto &workerProcess : workerProcesses_) {
        if (workerProcess != nullptr && workerProcess->IsProcessAlive()) {
            futs.emplace_back(pool.Submit([&workerProcess] {
                RETURN_IF_NOT_OK_APPEND_MSG(
                    workerProcess->Shutdown(),
                    FormatString("Worker process: %s shutdown failed.", workerProcess->GetAddr().ToString()));
                workerProcess.reset();
                return Status::OK();
            }));
        }
    }
    for (auto &fut : futs) {
        ASSIGN_IF_NOT_OK_PRINT_ERROR_MSG(rc, fut.get(), "Shutdown worker failed");
    }
    return rc;
}

Status ExternalCluster::AddNode(const std::string &workerAddress)
{
    const int num = 1;
    CHECK_FAIL_RETURN_STATUS(!workerAddress.empty(), K_INVALID, "address is empty");
    opts_.numWorkers += 1;
    HostPort workerAddr;
    RETURN_IF_NOT_OK(workerAddr.ParseString(workerAddress));
    opts_.workerConfigs.emplace_back(workerAddr);
    workerProcesses_.emplace_back(nullptr);
    return StartWorker(opts_.numWorkers - num);
}

Status ExternalCluster::ShutdownCoordinators()
{
    Status rc = Status::OK();
    for (auto &coordinatorProcess : coordinatorProcesses_) {
        if (coordinatorProcess->IsProcessAlive()) {
            ASSIGN_IF_NOT_OK_PRINT_ERROR_MSG(
                rc, coordinatorProcess->Shutdown(),
                FormatString("Coordinator process: %s shutdown failed.", coordinatorProcess->GetAddr().ToString()));
            coordinatorProcess->Shutdown();
        }
    }
    coordinatorProcesses_.clear();
    return rc;
}

Status ExternalCluster::ShutdownOBSs()
{
    Status rc = Status::OK();
    for (auto &csProcess : OBSProcesses_) {
        if (csProcess->IsProcessAlive()) {
            ASSIGN_IF_NOT_OK_PRINT_ERROR_MSG(
                rc, csProcess->Shutdown(),
                FormatString("OBS process: %s shutdown failed.", csProcess->GetAddr().ToString()));
            csProcess->Shutdown();
        }
    }
    OBSProcesses_.clear();
    return rc;
}

bool ExternalCluster::CheckWorkerProcess(uint32_t idx)
{
    auto workerProcess = workerProcesses_[idx].get();
    if (workerProcess->IsProcessAlive()) {
        return true;
    }
    return false;
}

Status ExternalCluster::KillWorker(uint32_t idx)
{
    auto workerProcess = workerProcesses_[idx].get();
    if (workerProcess->IsProcessAlive()) {
        return workerProcess->ShutdownByKill();
    }
    return Status(K_NOT_FOUND, "worker process is not alive.");
}

Status ExternalCluster::StopWorker(uint32_t idx)
{
    auto workerProcess = workerProcesses_[idx].get();
    if (workerProcess->IsProcessAlive()) {
        return workerProcess->Kill(SIGSTOP);
    }
    return Status(K_NOT_FOUND, "worker process is not alive.");
}

Status ExternalCluster::QuicklyShutdownWorker(uint32_t idx)
{
    Status rc = Status::OK();
    if (opts_.skipWorkerPreShutdown) {
        SetInjectAction(ClusterNodeType::WORKER, idx, "worker.PreShutDown.skip", "return(K_OK)");
    }
    auto workerProcess = workerProcesses_[idx].get();
    if (workerProcess->IsProcessAlive()) {
        ASSIGN_IF_NOT_OK(rc, workerProcess->Shutdown());
    }
    return rc;
}

Status ExternalCluster::ShutdownNode(ClusterNodeType nodeType, uint32_t idx)
{
    Status rc = Status::OK();

    /* 2nd shutdown worker. */
    if (ClusterNodeType::WORKER == nodeType) {
        auto workerProcess = workerProcesses_[idx].get();
        if (workerProcess->IsProcessAlive()) {
            ASSIGN_IF_NOT_OK(rc, workerProcess->Shutdown());
        }
    }

    if (ClusterNodeType::COORDINATOR == nodeType) {
        auto coordinatorProcess = coordinatorProcesses_[idx].get();
        if (coordinatorProcess->IsProcessAlive()) {
            ASSIGN_IF_NOT_OK(rc, coordinatorProcess->Shutdown());
        }
    }
    return rc;
}

Status ExternalCluster::StartNode(ClusterNodeType nodeType, uint32_t idx, const std::string &params)
{
    Subprocess *process = nullptr;
    RETURN_IF_NOT_OK(GetProcess(nodeType, idx, process));
    CHECK_FAIL_RETURN_STATUS(process != nullptr, K_NOT_FOUND, "Process is nullptr");
    if (nodeType == ClusterNodeType::WORKER) {
        (void)DeleteFile(FormatString("%s/worker%u/health", opts_.rootDir, idx));
    }
    if (!params.empty()) {
        process->AppendCmdParams(params);
    }
    RETURN_IF_NOT_OK(process->Start());
    return Status::OK();
}

Status ExternalCluster::GetProcess(ClusterNodeType nodeType, uint32_t idx, Subprocess *&process)
{
    switch (nodeType) {
        case ClusterNodeType::WORKER: {
            CHECK_FAIL_RETURN_STATUS(idx < workerProcesses_.size(), K_INVALID, "Invalid index.");
            process = workerProcesses_[idx].get();
            if (process->IsProcessAlive()) {
                process->Shutdown();
            }
            break;
        }
        case ClusterNodeType::COORDINATOR: {
            CHECK_FAIL_RETURN_STATUS(idx < coordinatorProcesses_.size(), K_INVALID, "Invalid index.");
            process = coordinatorProcesses_[idx].get();
            if (process->IsProcessAlive()) {
                process->Shutdown();
            }
            break;
        }
        default:
            RETURN_STATUS(K_INVALID, "Invalid node type.");
    }
    return Status::OK();
}

Status ExternalCluster::GetProcess(ClusterNodeType nodeType, uint32_t idx, ServerProcess *&process)
{
    switch (nodeType) {
        case ClusterNodeType::WORKER: {
            CHECK_FAIL_RETURN_STATUS(idx < workerProcesses_.size(), K_INVALID, "Invalid index.");
            process = workerProcesses_[idx].get();
            break;
        }
        default:
            RETURN_STATUS(K_INVALID, "Invalid node type.");
    }
    CHECK_FAIL_RETURN_STATUS(process != nullptr, K_NOT_FOUND, "Process is nullptr");
    return Status::OK();
}

Status ExternalCluster::SetInjectAction(ClusterNodeType nodeType, uint32_t idx, const std::string &name,
                                        const std::string &action)
{
    ServerProcess *process = nullptr;
    RETURN_IF_NOT_OK(GetProcess(nodeType, idx, process));
    return process->SetInjectAction(name, action);
}

Status ExternalCluster::ClearInjectAction(ClusterNodeType nodeType, uint32_t idx, const std::string &name)
{
    ServerProcess *process = nullptr;
    RETURN_IF_NOT_OK(GetProcess(nodeType, idx, process));
    return process->ClearInjectAction(name);
}

Status ExternalCluster::GetInjectActionExecuteCount(ClusterNodeType nodeType, uint32_t idx, const std::string &name,
                                                    uint64_t &executCount)
{
    ServerProcess *process = nullptr;
    RETURN_IF_NOT_OK(GetProcess(nodeType, idx, process));
    return process->GetInjectActionExecuteCount(name, executCount);
}

size_t ExternalCluster::GetGCSNum() const
{
    if (opts_.isObjectCache) {
        return 0;
    }
    return gcsProcesses_.size();
}

size_t ExternalCluster::GetWorkerNum() const
{
    return workerProcesses_.size();
}

std::string ExternalCluster::GetCoordinatorAddrs() const
{
    return BuildCoordinatorAddressList(opts_.coordinatorConfigs);
}

Status ExternalCluster::CreateCoordinatorProxy(std::unique_ptr<ICoordinatorServiceProxy> &proxy) const
{
    proxy = MakeClusterCoordinatorProxy(GetCoordinatorAddrs());
    return proxy->Init();
}

Status ExternalCluster::DeleteCoordinatorValue(const std::string &key) const
{
    std::unique_ptr<ICoordinatorServiceProxy> proxy;
    RETURN_IF_NOT_OK(CreateCoordinatorProxy(proxy));
    int64_t deleted = 0;
    int64_t revision = 0;
    return proxy->DeleteRange(key, "", deleted, revision);
}

Status ExternalCluster::ReadCoordinatorValue(const std::string &key, std::string &value) const
{
    std::unique_ptr<ICoordinatorServiceProxy> proxy;
    RETURN_IF_NOT_OK(CreateCoordinatorProxy(proxy));
    std::vector<KeyValueEntry> entries;
    int64_t revision = 0;
    RETURN_IF_NOT_OK(proxy->Range(key, "", entries, revision, DEFAULT_COORDINATOR_RPC_TIMEOUT_MS, nullptr));
    CHECK_FAIL_RETURN_STATUS(entries.size() == 1, K_NOT_FOUND, "Expected one Coordinator value for " + key);
    value = std::move(entries.front().value);
    return Status::OK();
}

Status ExternalCluster::ReadClusterTopology(ClusterTopologyPb &topology, const std::string &clusterName) const
{
    std::unique_ptr<cluster::TopologyKeyHelper> keys;
    RETURN_IF_NOT_OK(cluster::TopologyKeyHelper::Create(clusterName.empty() ? opts_.clusterName : clusterName, keys));
    std::string bytes;
    RETURN_IF_NOT_OK(ReadCoordinatorValue(keys->TopologyTable() + "/", bytes));
    ClusterTopologyPb candidate;
    CHECK_FAIL_RETURN_STATUS(candidate.ParseFromString(bytes), K_RUNTIME_ERROR, "Failed to parse ClusterTopologyPb");
    topology = std::move(candidate);
    return Status::OK();
}

Status ExternalCluster::GetCoordinatorAddr(uint32_t idx, HostPort &addr) const
{
    CHECK_FAIL_RETURN_STATUS(idx < coordinatorProcesses_.size(), StatusCode::K_INVALID, "Invalid idx.");
    addr = coordinatorProcesses_[idx]->GetAddr();
    return Status::OK();
}

Status ExternalCluster::GetGCSAddr(uint32_t idx, HostPort &addr) const
{
    CHECK_FAIL_RETURN_STATUS(!opts_.isObjectCache, K_INVALID, "No GCS in object cache.");
    CHECK_FAIL_RETURN_STATUS(idx < gcsProcesses_.size(), StatusCode::K_INVALID, "Invalid idx.");
    addr = gcsProcesses_[idx].first->GetAddr();
    return Status::OK();
}

Status ExternalCluster::GetWorkerAddr(uint32_t idx, HostPort &addr) const
{
    CHECK_FAIL_RETURN_STATUS(idx < workerProcesses_.size(), StatusCode::K_INVALID, "Invalid idx.");
    RETURN_RUNTIME_ERROR_IF_NULL(workerProcesses_[idx]);
    addr = workerProcesses_[idx]->GetAddr();
    return Status::OK();
}

Status ExternalCluster::GetOBSAddr(uint32_t idx, HostPort &addr) const
{
    CHECK_FAIL_RETURN_STATUS(idx < OBSProcesses_.size(), StatusCode::K_INVALID, "Invalid idx.");
    addr = OBSProcesses_[idx]->GetAddr();
    return Status::OK();
}

Status ExternalCluster::GetMetaServerAddr(HostPort &addr) const
{
    CHECK_FAIL_RETURN_STATUS(opts_.isObjectCache, K_INVALID, "No meta server in file cache.");
    CHECK_FAIL_RETURN_STATUS(opts_.workerConfigs.size() > 0, K_INVALID, "No worker address provided.");
    addr = opts_.workerConfigs[0];
    return Status::OK();
}

pid_t ExternalCluster::GetGCSPid(uint32_t idx) const
{
    if (!opts_.isObjectCache && idx < gcsProcesses_.size()) {
        return gcsProcesses_[idx].first->Pid();
    } else {
        return static_cast<pid_t>(-1);
    }
}

pid_t ExternalCluster::GetWorkerPid(uint32_t idx) const
{
    if (idx < workerProcesses_.size()) {
        return workerProcesses_[idx]->Pid();
    } else {
        return static_cast<pid_t>(-1);
    }
}

Status ExternalCluster::WaitForExpectedResult(std::function<Status()> function, int timeoutSecs,
                                              StatusCode expectedStatusCode)
{
    timeval now;
    gettimeofday(&now, nullptr);
    time_t deadline = now.tv_sec + timeoutSecs;
    int intervals = 200;
    Status res;
    while (true) {
        res = function();
        if (res.GetCode() == expectedStatusCode) {
            break;
        }
        timeval curr;
        gettimeofday(&curr, nullptr);
        CHECK_FAIL_RETURN_STATUS(curr.tv_sec < deadline, StatusCode::K_RUNTIME_ERROR,
                                 "wait for expected result timeout");
        std::this_thread::sleep_for(std::chrono::milliseconds(intervals));
    }
    return Status::OK();
}

Status ExternalCluster::StartCoordinatorCluster()
{
    RETURN_OK_IF_TRUE(opts_.numCoordinators == 0);
    CHECK_FAIL_RETURN_STATUS(opts_.numCoordinators <= opts_.coordinatorConfigs.size(), StatusCode::K_RUNTIME_ERROR,
                             "The number of coordinatorConfigs is less than numCoordinators.");
    for (size_t i = 0; i < opts_.numCoordinators; ++i) {
        RETURN_IF_NOT_OK(StartCoordinatorNode(i));
    }
    size_t leaderIndex = 0;
    RETURN_IF_NOT_OK(FindReadyCoordinatorLeader(opts_.coordinatorConfigs, opts_.numCoordinators, leaderIndex));
    if (leaderIndex != 0) {
        std::swap(opts_.coordinatorConfigs[0], opts_.coordinatorConfigs[leaderIndex]);
    }
    return Status::OK();
}

Status ExternalCluster::StartWorkers()
{
    if (opts_.numWorkers == 0) {
        LOG(INFO) << "The value of numWorkers is 0. Therefore, the worker is not started.";
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(opts_.numWorkers <= opts_.workerConfigs.size(), StatusCode::K_RUNTIME_ERROR,
                             "The number of workerConfigs is less than numWorkers.");
    bool isWait = opts_.waitWorkerReady;
    opts_.waitWorkerReady = false;
    for (size_t i = 0; i < opts_.numWorkers; ++i) {
        RETURN_IF_NOT_OK(StartWorker(i));
    }
    if (isWait) {
        opts_.waitWorkerReady = true;
        for (size_t i = 0; i < opts_.numWorkers; ++i) {
            RETURN_IF_NOT_OK(WaitNodeReady(WORKER, i, WAIT_TIMEOUT_SECS));
        }
    }
    return Status::OK();
}

Status ExternalCluster::WaitUntilClusterReadyOrTimeout(int timeoutSecs)
{
    timeval now;
    gettimeofday(&now, nullptr);
    time_t deadLine = now.tv_sec + timeoutSecs;

    std::vector<std::string> allAddrs;
    for (size_t i = 0; i < opts_.numWorkers; ++i) {
        allAddrs.push_back(workerProcesses_[i]->GetAddr().ToString());
    }
    for (size_t i = 0; i < opts_.numCoordinators; ++i) {
        allAddrs.push_back(coordinatorProcesses_[i]->GetAddr().ToString());
    }
    // Check whether the RPC service is started by verifying the process listens on the IP port.
    // The same configured port is used regardless of transport, so a single
    // CheckIpPortListen suffices.
    for (auto addr : allAddrs) {
        timeval curr;
        gettimeofday(&curr, nullptr);
        int timeout = deadLine - curr.tv_sec;
        RETURN_IF_NOT_OK(CheckIpPortListen(addr, timeout));
    }

    LOG(INFO) << "All processes are started successfully. numWorkers:" << opts_.numWorkers;

    return Status::OK();
}

Status ExternalCluster::CheckIpPortListen(const std::string &addr, int timeoutSecs)
{
    timeval now;
    gettimeofday(&now, nullptr);
    time_t deadLine = now.tv_sec + timeoutSecs;
    HostPort hostPort;
    RETURN_IF_NOT_OK(hostPort.ParseString(addr));
    Status lastRc = Status::OK();
    while (true) {
        lastRc = TryConnectTcpPort(hostPort);
        if (lastRc.IsOk()) {
            break;
        }
        timeval curr;
        gettimeofday(&curr, nullptr);
        CHECK_FAIL_RETURN_STATUS(
            curr.tv_sec < deadLine, StatusCode::K_RUNTIME_ERROR,
            FormatString("Process startup timed out. address: %s, port status: %s", addr, lastRc.ToString()));
        std::this_thread::sleep_for(std::chrono::milliseconds(PORT_LISTEN_POLL_INTERVAL_MS));
    }
    return Status::OK();
}

Status ExternalCluster::CheckProbeFile(const std::string &filepath, int timeoutSecs, pid_t pid)
{
    timeval now;
    gettimeofday(&now, nullptr);
    time_t deadLine = now.tv_sec + timeoutSecs;
    while (true) {
        if (access(filepath.c_str(), F_OK) != -1) {
            break;
        }
        // process does not exist
        if (kill(pid, 0) != 0) {
            return Status(K_NOT_READY, "Subprocess not exist.");
        }
        // process is defunct
        int status;
        if (waitpid(pid, &status, WNOHANG) != 0) {
            return Status(K_NOT_READY, "Subprocess is abnormal.");
        }
        timeval curr;
        gettimeofday(&curr, nullptr);
        CHECK_FAIL_RETURN_STATUS(curr.tv_sec < deadLine, StatusCode::K_RUNTIME_ERROR,
                                 FormatString("CheckHealthFile timed out, %s", filepath));
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return Status::OK();
}

Status ExternalCluster::WaitNodeReady(ClusterNodeType nodeType, uint32_t index, int timeoutSecs)
{
    switch (nodeType) {
        case ClusterNodeType::WORKER: {
            std::stringstream healthCheckPath;
            healthCheckPath << opts_.rootDir << "/worker" << index << "/health";
            return CheckProbeFile(healthCheckPath.str(), timeoutSecs, GetWorkerPid(index));
        }
        default:
            RETURN_STATUS(StatusCode::K_INVALID, "Invalid nodeType:" + std::to_string(nodeType));
    }
}

bool ExternalCluster::IsWorkerLiveness(uint32_t index)
{
    const std::string workerProbePath = FormatString("%s/worker%d/health", opts_.rootDir, index);
    struct stat probeStat;
    if (stat(workerProbePath.c_str(), &probeStat) != 0) {
        LOG(ERROR) << "Stat worker probe failed: " << StrErr(errno);
        return false;
    }
    return time(nullptr) - probeStat.st_mtime <= static_cast<time_t>(opts_.livenessProbeTimeoutS);
}

Status ExternalCluster::StartOBS()
{
    if (opts_.numOBS == 0) {
        LOG(INFO) << "The value of numOBS is 0. Therefore, the OBS is not started.";
        return Status::OK();
    }
    CHECK_FAIL_RETURN_STATUS(opts_.numOBS <= opts_.OBSIpAddrs.size(), StatusCode::K_RUNTIME_ERROR,
                             "The number of OBSIpAddrs is less than numOBS.");

    for (size_t i = 0; i < opts_.numOBS; ++i) {
        RETURN_IF_NOT_OK(StartOBS(i));
    }
    return Status::OK();
}

Status ExternalCluster::ClearRootDir()
{
    return RemoveAll(opts_.rootDir);
}

Status ExternalCluster::ClearSocketDir()
{
    return RemoveAll(opts_.socketDir);
}

std::string ExternalCluster::GetSocketDir()
{
    return opts_.socketDir;
}

std::vector<std::string> ExternalCluster::GetGCSFragmentStoreDirs(uint32_t idx)
{
    std::string rootDir = opts_.rootDir + "/gcs" + std::to_string(idx);
    std::vector<std::string> dirs;
    dirs.push_back(rootDir + "/fragment_store_0");
    dirs.push_back(rootDir + "/fragment_store_1");
    return dirs;
}

std::string ExternalCluster::GetNASDir()
{
    return opts_.nasDir;
}

Status ExternalCluster::StartCoordinatorNode(int index)
{
    std::string coordinatorCmd = COORDINATOR_BIN_PATH;
    std::string rootDir = opts_.rootDir + "/coordinator" + std::to_string(index);
    if (opts_.enableCoordinatorElection) {
        if (!opts_.coordinatorBinPath.empty()) {
            coordinatorCmd = opts_.coordinatorBinPath;
        }
        std::string coordinatorPeers;
        for (const auto &config : opts_.coordinatorConfigs) {
            if (!coordinatorPeers.empty()) {
                coordinatorPeers += ",";
            }
            coordinatorPeers += config.ToString();
        }
        coordinatorCmd += " -coordinator_raft_initial_peers=" + coordinatorPeers
                          + " -coordinator_raft_data_dir=" + rootDir
                          + "/raft -coordinator_raft_heartbeat_interval_ms=50"
                            " -coordinator_raft_election_timeout_ms=300"
                            " -coordinator_member_failure_grace_ms=5000"
                            " -coordinator_discovery_retry_interval_ms=100";
    }
    coordinatorCmd += " -coordinator_address=" + opts_.coordinatorConfigs[index].ToString() + " -log_dir=" + rootDir
                      + "/log -v=" + std::to_string(opts_.vLogLevel) + " " + opts_.coordinatorGflagParams;
    if (!opts_.enableCoordinatorElection && opts_.numCoordinators > 1
        && opts_.coordinatorGflagParams.find("-coordinator_raft_initial_peers=") == std::string::npos) {
        coordinatorCmd += " -coordinator_raft_initial_peers=" + BuildCoordinatorAddressList(opts_.coordinatorConfigs);
    }
    if (!opts_.enableCoordinatorElection && opts_.numCoordinators > 1
        && opts_.coordinatorGflagParams.find("-coordinator_raft_data_dir=") == std::string::npos) {
        coordinatorCmd += " -coordinator_raft_data_dir=" + rootDir + "/raft";
    }
    LOG(INFO) << "Launch coordinator [" << index << "] command: " << coordinatorCmd;
    auto coordinatorProcess = std::make_unique<CoordinatorProcess>(coordinatorCmd, opts_.coordinatorConfigs[index]);
    RETURN_IF_NOT_OK(coordinatorProcess->Start());
    TestPortAllocator::Instance().RegisterChildPid(opts_.coordinatorConfigs[index].Port(), coordinatorProcess->Pid());
    coordinatorProcesses_.emplace_back(std::move(coordinatorProcess));
    return Status::OK();
}

std::string ExternalCluster::AddGFlagForWorkerStart(std::string &flag)
{
    std::string oldFlag = opts_.workerGflagParams;
    opts_.workerGflagParams += flag;
    return oldFlag;
}

void ExternalCluster::SetGFlagForWorkerStart(std::string &flag)
{
    opts_.workerGflagParams = flag;
}

Status ExternalCluster::StartForkWorkerProcess()
{
    if (pipe(pipeFd_) == -1) {
        int err = errno;
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR, "Unable to create pipe: " + StrErr(err));
    }

    workerForkPid_ = fork();
    if (workerForkPid_ == -1) {
        int err = errno;
        RETURN_STATUS(StatusCode::K_RUNTIME_ERROR, "Unable to start control process: " + StrErr(err));
    } else if (workerForkPid_ == 0) {
        prctl(PR_SET_PDEATHSIG, SIGKILL);
        close(pipeFd_[1]);
        Status rc = Status::OK();
        while (read(pipeFd_[0], &message_, sizeof(message_)) > 0) {
            if (message_ == -1) {
                LOG_IF_ERROR(ShutdownWorkers(), "Shutdown workers failed");
                break;
            }
            rc = StartWorker(message_);
            if (rc.IsError()) {
                break;
            }
        }
        close(pipeFd_[0]);
        LOG_IF_ERROR(rc, "Failed to start worker by fork process");
        _exit(rc.IsOk() ? EXIT_SUCCESS : EXIT_FAILURE);
    } else {
        close(pipeFd_[0]);
    }
    return Status::OK();
}

Status ExternalCluster::StartWorkerByForkProcess(int index)
{
    message_ = index;
    ssize_t n = write(pipeFd_[1], &message_, sizeof(message_));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(n > 0, K_RUNTIME_ERROR, "Send msg to pipe failed");

    auto workerProcess = std::make_unique<WorkerProcess>("", opts_.workerConfigs[index]);
    RETURN_IF_NOT_OK(workerProcess->SetRunningMode());
    workerProcesses_[index].reset(workerProcess.release());

    return Status::OK();
}

Status ExternalCluster::FinishForkWorkerProcess()
{
    message_ = -1;
    ssize_t n = write(pipeFd_[1], &message_, sizeof(message_));
    if (n < 0) {
        LOG(ERROR) << "Failed to set finish to forkWorker";
    }
    close(pipeFd_[1]);
    int status = 0;
    pid_t ret = 0;
    do {
        ret = waitpid(workerForkPid_, &status, 0);
    } while (ret == -1 && errno == EINTR);
    auto pid = workerForkPid_;
    workerForkPid_ = -1;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(ret == pid, K_RUNTIME_ERROR,
                                         FormatString("Wait fork worker process failed: %s", StrErr(errno)));
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(WIFEXITED(status) && WEXITSTATUS(status) == EXIT_SUCCESS, K_RUNTIME_ERROR,
                                         FormatString("Fork worker process exited abnormally, status: %d", status));
    return Status::OK();
}

Status ExternalCluster::StartWorker(int index, std::string gFlag)
{
    std::string cmd = ResolveWorkerBinPath();
    CHECK_FAIL_RETURN_STATUS(FileExist(cmd), K_NOT_FOUND, "Cannot find worker binary: " + cmd);
    std::string rootDir = opts_.rootDir + "/worker" + std::to_string(index);
    (void)DeleteFile(rootDir + "/health");
    AppendWorkerRuntimeFlags(index, rootDir, gFlag, cmd);
    RETURN_IF_NOT_OK(AppendWorkerBackendFlags(cmd));
    std::string logCmd = cmd;
    for (const std::string flag : { "-obs_access_key=", "-obs_secret_key=" }) {
        size_t pos = 0;
        while ((pos = logCmd.find(flag, pos)) != std::string::npos) {
            pos += flag.size();
            const auto end = logCmd.find(' ', pos);
            logCmd.replace(pos, end == std::string::npos ? std::string::npos : end - pos, "******");
        }
    }
    LOG(INFO) << "Launch worker [" << index << "] command: " << logCmd;
    auto workerProcess = std::make_unique<WorkerProcess>(cmd, opts_.workerConfigs[index]);
    std::string workerName = "worker_" + std::to_string(index);
    workerProcess->SetEnv({ std::make_pair("POD_NAME", workerName) });
    RETURN_IF_NOT_OK(workerProcess->Start());
    TestPortAllocator::Instance().RegisterChildPid(opts_.workerConfigs[index].Port(), workerProcess->Pid());
    workerProcesses_[index].reset(workerProcess.release());
    if (opts_.waitWorkerReady) {
        RETURN_IF_NOT_OK(WaitNodeReady(WORKER, index, WAIT_TIMEOUT_SECS));
    }
    LOG(INFO) << "Launch worker [" << index << "] success";
    return Status::OK();
}

void ExternalCluster::AppendWorkerRuntimeFlags(int index, const std::string &rootDir, const std::string &gFlag,
                                               std::string &cmd)
{
    std::string logDir = rootDir + "/log";
    std::string healthFile = rootDir + "/health";
    std::string spillDir;
    if (opts_.enableSpill) {
        spillDir = rootDir + "/spill";
    }
    if (opts_.isStreamCacheCase) {
        opts_.numOcThreadNum = 1;
        opts_.workerGflagParams = " -sc_regular_socket_num=" + std::to_string(opts_.numScRegularSocket)
                                  + " -sc_stream_socket_num=" + std::to_string(opts_.numScStreamSocket) + " "
                                  + opts_.workerGflagParams;
    } else {
        opts_.workerGflagParams = " -sc_regular_socket_num=0 -sc_stream_socket_num=0 " + opts_.workerGflagParams;
    }
    std::string injectActions = "test.start.notWait:call(0)"
                                + (opts_.injectActions.empty() ? "" : ";" + opts_.injectActions)
                                + (opts_.disableRocksDB ? ";master.disableRocksDb:1*call()" : "");
    cmd += " -worker_address=" + opts_.workerConfigs[index].ToString() + " -unix_domain_socket_dir=" + opts_.socketDir
           + " -log_dir=" + logDir + " -v=" + std::to_string(opts_.vLogLevel) + " -health_check_path=" + healthFile
           + " -l2_cache_delete_thread_num=4" + " -inject_actions=" + injectActions + " -spill_directory=" + spillDir
           + " " + opts_.workerGflagParams + " " + gFlag + " -yuanrong_iam_url=" + opts_.yuanrong_iam_url
           + " -rocksdb_background_threads=" + std::to_string(opts_.numRocksDBThreads)
           + " -oc_thread_num=" + std::to_string(opts_.numOcThreadNum)
           + " -spill_thread_num=" + std::to_string(opts_.numSpillThreadNum);
    cmd += " -system_access_key=" + opts_.systemAccessKey + " -system_secret_key=" + opts_.systemSecretKey
           + " -tenant_access_key=" + opts_.tenantAccessKey + " -tenant_secret_key=" + opts_.tenantSecretKey;

    auto &specifyParams = opts_.workerSpecifyGflagParams;
    if (specifyParams.find(index) != specifyParams.end()) {
        cmd += " " + specifyParams[index];
    }
    if (opts_.isObjectCache) {
        cmd += " -rocksdb_store_dir=" + rootDir + "/rocksdb ";
    }
}

Status ExternalCluster::AppendWorkerBackendFlags(std::string &cmd)
{
    if (opts_.numCoordinators > 0) {
        CHECK_FAIL_RETURN_STATUS(!opts_.coordinatorConfigs.empty(), K_RUNTIME_ERROR, "Coordinator address is empty.");
        size_t coordinatorIndex = 0;
        if (opts_.enableCoordinatorElection) {
            RETURN_IF_NOT_OK(FindReadyCoordinatorLeader(opts_.coordinatorConfigs, opts_.numCoordinators, coordinatorIndex));
        }
        cmd += " -coordinator_address=" + BuildCoordinatorAddressList(opts_.coordinatorConfigs, coordinatorIndex);
    }



    // Every Worker launch must carry the isolated test cluster name.
    cmd += " -cluster_name=" + opts_.clusterName;

    if (opts_.numOBS > 0) {
        cmd += FormatString(
            " -l2_cache_type=obs "
            "-obs_endpoint=%s -obs_access_key=3rtJpvkP4zowTDsx6XiE "
            "-obs_secret_key=SJx5Zecs7SL7I6Au9XpylG9LwPF29kMwIxisI5Xs"
            " -obs_bucket=test ",
            opts_.OBSIpAddrs[0].ToString());
    }
    return Status::OK();
}

Status ExternalCluster::RestartWorkerAndWaitReadyOneByOne(std::initializer_list<uint32_t> indexes, int signal,
                                                          int maxWaitTimeSec)
{
    for (auto i : indexes) {
        if (signal == SIGTERM) {
            RETURN_IF_NOT_OK(ShutdownNode(WORKER, i));
        } else {
            RETURN_IF_NOT_OK(KillWorker(i));
        }
        RETURN_IF_NOT_OK(StartNode(WORKER, i, " -client_reconnect_wait_s=1"));
        RETURN_IF_NOT_OK(WaitNodeReady(WORKER, i, maxWaitTimeSec));
    }
    return Status::OK();
}

Status ExternalCluster::StartOBS(int index)
{
    std::string rootDir = opts_.rootDir + "/OBS/";
    if (!FileExist(rootDir)) {
        const int permission = 0700;
        RETURN_IF_NOT_OK(CreateDir(rootDir, true, permission));
    }
    // Locate mock_obs_service.py relative to the source tree. Bazel and ctest set
    // TEST_SRCDIR + TEST_WORKSPACE so the script path is independent of cwd — this
    // works in both bazel and cmake build layouts. Fall back to the old getcwd()
    // + relative-path method for environments that don't define these variables.
    const char *srcdir = getenv("TEST_SRCDIR");
    const char *workspace = getenv("TEST_WORKSPACE");
    std::string mockOBS;
    if (srcdir && workspace) {
        mockOBS = std::string(srcdir) + "/" + std::string(workspace) +
                  "/tests/st/cluster/mock_obs_service.py";
    } else {
        char cwd[PATH_MAX + 1];
        if (getcwd(cwd, sizeof(cwd)) == NULL) {
            RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR, "getcwd failed");
        }
        mockOBS = std::string(cwd) + "/../../../tests/st/cluster/mock_obs_service.py";
    }
    if (!FileExist(mockOBS)) {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR, "cannot find the mock OBS service at " + mockOBS);
    }
    std::string cmd = FormatString("python3 %s %s %d %s", mockOBS, opts_.OBSIpAddrs[index].Host(),
                                   opts_.OBSIpAddrs[index].Port(), rootDir);
    LOG(INFO) << "Launch mock OBS [" << index << "] command: " << cmd;
    auto csProcess = std::make_unique<OBSProcess>(cmd, opts_.OBSIpAddrs[index]);
    RETURN_IF_NOT_OK(csProcess->Start());
    TestPortAllocator::Instance().RegisterChildPid(opts_.OBSIpAddrs[index].Port(), csProcess->Pid());
    OBSProcesses_.emplace_back(std::move(csProcess));
    return Status::OK();
}

Status ExternalCluster::StartWorkerAndWaitReady(std::initializer_list<uint32_t> indexes, int maxWaitTimeSec)
{
    for (auto i : indexes) {
        RETURN_IF_NOT_OK(StartWorker(i));
    }
    for (auto i : indexes) {
        RETURN_IF_NOT_OK(WaitNodeReady(WORKER, i, maxWaitTimeSec));
    }
    return Status::OK();
}

Status ExternalCluster::StartWorkerAndWaitReady(const std::initializer_list<uint32_t> indexes,
                                                const std::string &workerFlags, int maxWaitTimeSec)
{
    for (auto i : indexes) {
        RETURN_IF_NOT_OK(StartWorker(i, workerFlags));
    }
    for (auto i : indexes) {
        RETURN_IF_NOT_OK(WaitNodeReady(WORKER, i, maxWaitTimeSec));
    }
    return Status::OK();
}

Status ExternalCluster::StartWorkerAndWaitReady(const std::initializer_list<uint32_t> indexes,
                                                const std::unordered_map<uint32_t, std::string> &workerFlags,
                                                int maxWaitTimeSec, const std::string &defaultWorkerFlags)
{
    for (auto i : indexes) {
        std::string flags = " " + defaultWorkerFlags;
        auto iter = workerFlags.find(i);
        if (iter != workerFlags.end()) {
            flags = " " + iter->second;
        }
        RETURN_IF_NOT_OK(StartWorker(i, flags));
    }
    for (auto i : indexes) {
        RETURN_IF_NOT_OK(WaitNodeReady(WORKER, i, maxWaitTimeSec));
    }
    return Status::OK();
}

ExternalClusterOptions::ExternalClusterOptions()
    : BaseClusterOptions(),
      rootDir(std::string(LLT_BIN_PATH) + "/ds"),
      maxLogSizeMb(DEFAULT_maxLogSizeMb),
      totalLogSizeMb(DEFAULT_totalLogSizeMb),
      logRollingSecs(DEFAULT_logRollingSecs),
      vLogLevel(1),
      logCompress(true),
      isObjectCache(true),
      waitWorkerReady(true),
      waitAfterStart(false),
      livenessProbeTimeoutS(150),
      skipWorkerPreShutdown(true),
      isStreamCacheCase(false),
      disableRocksDB(true)
{
}
}  // namespace st
}  // namespace datasystem
