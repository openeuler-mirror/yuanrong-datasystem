/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "datasystem/common/rdma/urma_dlopen_util.h"

#ifndef USE_URMA_MOCK

#include <dlfcn.h>
#include <atomic>
#include <initializer_list>
#include <string>
#include <type_traits>

#include "datasystem/common/log/log.h"
#include "datasystem/common/util/dlutils.h"

namespace {
void *OpenLibrary(std::initializer_list<const char *> candidates, int flags = RTLD_NOW | RTLD_LOCAL)
{
    std::string errors;
    for (const char *name : candidates) {
        if (void *handle = dlopen(name, flags)) {
            return handle;
        }
        errors += std::string(name) + ": " + datasystem::GetDlErrorMsg() + " ";
    }
    LOG(WARNING) << "Cannot load host UMDK library: " << errors;
    return nullptr;
}

void *OpenUrma()
{
    auto *handle = OpenLibrary({ "liburma.so.0", "liburma.so" });
    // Some UMDK versions use ub_str_to_* without declaring libtpsa in DT_NEEDED.
    if (!handle && OpenLibrary({ "libtpsa.so.0", "libtpsa.so" }, RTLD_NOW | RTLD_GLOBAL)) {
        handle = OpenLibrary({ "liburma.so.0", "liburma.so" });
    }
    return handle;
}

struct UrmaApi {
    void *core = OpenUrma();
    bool valid = true;
#ifdef BONDP_HAS_DATAPATH_QUERY
    void *bond = core ? OpenLibrary({ "liburma_ubagg.so.0", "liburma_ubagg.so",
                                     "/usr/lib64/urma/liburma_ubagg.so.0", "/usr/lib64/urma/liburma_ubagg.so" })
                      : nullptr;
#endif

    template <typename Fn>
    Fn Resolve(void *handle, const char *name)
    {
        if (!valid) {
            return nullptr;
        }
        if (!handle) {
            LOG(ERROR) << "Cannot load host " << (core ? "liburma_ubagg" : "liburma") << " for " << name;
            valid = false;
            return nullptr;
        }
        auto fn = datasystem::DlsymWithCast<Fn>(handle, name);
        valid = fn != nullptr;
        return fn;
    }

#define URMA_SYMBOL(handle, name) decltype(&(name)) name##Fn = Resolve<decltype(name##Fn)>((handle), #name)
    URMA_SYMBOL(core, urma_init);
    URMA_SYMBOL(core, urma_uninit);
    URMA_SYMBOL(core, urma_register_log_func);
    URMA_SYMBOL(core, urma_unregister_log_func);
    URMA_SYMBOL(core, urma_get_device_list);
    URMA_SYMBOL(core, urma_get_device_by_name);
    URMA_SYMBOL(core, urma_query_device);
    URMA_SYMBOL(core, urma_get_eid_list);
    URMA_SYMBOL(core, urma_free_eid_list);
    URMA_SYMBOL(core, urma_create_context);
    URMA_SYMBOL(core, urma_delete_context);
    URMA_SYMBOL(core, urma_set_context_opt);
    URMA_SYMBOL(core, urma_user_ctl);
    URMA_SYMBOL(core, urma_create_jfce);
    URMA_SYMBOL(core, urma_delete_jfce);
    URMA_SYMBOL(core, urma_create_jfc);
    URMA_SYMBOL(core, urma_delete_jfc);
    URMA_SYMBOL(core, urma_rearm_jfc);
    URMA_SYMBOL(core, urma_create_jfr);
    URMA_SYMBOL(core, urma_delete_jfr);
    URMA_SYMBOL(core, urma_create_jetty);
    URMA_SYMBOL(core, urma_delete_jetty);
    URMA_SYMBOL(core, urma_modify_jetty);
    URMA_SYMBOL(core, urma_register_seg);
    URMA_SYMBOL(core, urma_wait_jfc);
    URMA_SYMBOL(core, urma_poll_jfc);
    URMA_SYMBOL(core, urma_ack_jfc);
    URMA_SYMBOL(core, urma_import_jetty);
    URMA_SYMBOL(core, urma_unimport_jetty);
    URMA_SYMBOL(core, urma_get_rjetty);
    URMA_SYMBOL(core, urma_put_rjetty);
    URMA_SYMBOL(core, urma_post_jetty_send_wr);
    URMA_SYMBOL(core, urma_import_seg);
    URMA_SYMBOL(core, urma_get_seg_ctx);
    URMA_SYMBOL(core, urma_put_seg_ctx);
    URMA_SYMBOL(core, urma_unregister_seg);
    URMA_SYMBOL(core, urma_unimport_seg);
    URMA_SYMBOL(core, urma_get_async_event);
    URMA_SYMBOL(core, urma_ack_async_event);
    URMA_SYMBOL(core, urma_start_perf);
    URMA_SYMBOL(core, urma_stop_perf);
    URMA_SYMBOL(core, urma_get_perf_info);
#ifdef BONDP_HAS_DATAPATH_QUERY
    URMA_SYMBOL(bond, bondp_get_cr_local_port_id);
#endif
#ifdef BUILD_PIPLN_H2D
    URMA_SYMBOL(core, urma_post_jfs_wr);
    URMA_SYMBOL(core, urma_post_jfr_wr);
    URMA_SYMBOL(core, urma_post_jetty_recv_wr);
#endif
#undef URMA_SYMBOL
};

std::atomic<const UrmaApi *> g_api{ nullptr };

template <auto Member, typename... Args>
auto Invoke(Args... args)
{
    const auto *api = g_api.load(std::memory_order_acquire);
    if (api) {
        return (api->*Member)(args...);
    }
    using Result = decltype((api->*Member)(args...));
    if constexpr (std::is_same_v<Result, urma_status_t> || std::is_same_v<Result, int>) {
        return static_cast<Result>(-1);
    } else if constexpr (!std::is_void_v<Result>) {
        return Result{};
    }
}
}  // namespace

namespace datasystem {
namespace urma_dlopen {

bool Init()
{
    // Publish only a complete table. Keep handles alive for late completions and resource destructors.
    static const UrmaApi api;
    if (api.valid) {
        g_api.store(&api, std::memory_order_release);
    }
    return api.valid;
}

bool IsAvailable()
{
    return g_api.load(std::memory_order_acquire) != nullptr;
}

void Cleanup()
{
}

}  // namespace urma_dlopen
}  // namespace datasystem

urma_status_t ds_urma_init(const urma_init_attr_t *attr)
{
    return Invoke<&UrmaApi::urma_initFn>(const_cast<urma_init_attr_t *>(attr));
}

urma_status_t ds_urma_uninit(void)
{
    return Invoke<&UrmaApi::urma_uninitFn>();
}

urma_status_t ds_urma_register_log_func(urma_log_cb_t log_cb)
{
    return Invoke<&UrmaApi::urma_register_log_funcFn>(log_cb);
}

urma_status_t ds_urma_unregister_log_func(void)
{
    return Invoke<&UrmaApi::urma_unregister_log_funcFn>();
}

urma_device_t **ds_urma_get_device_list(int *dev_num)
{
    return Invoke<&UrmaApi::urma_get_device_listFn>(dev_num);
}

urma_device_t *ds_urma_get_device_by_name(char *name)
{
    return Invoke<&UrmaApi::urma_get_device_by_nameFn>(name);
}

urma_status_t ds_urma_query_device(urma_device_t *device, urma_device_attr_t *attr)
{
    return Invoke<&UrmaApi::urma_query_deviceFn>(device, attr);
}

urma_eid_info_t *ds_urma_get_eid_list(urma_device_t *device, uint32_t *eid_count)
{
    return Invoke<&UrmaApi::urma_get_eid_listFn>(device, eid_count);
}

void ds_urma_free_eid_list(urma_eid_info_t *eid_list)
{
    Invoke<&UrmaApi::urma_free_eid_listFn>(eid_list);
}

urma_context_t *ds_urma_create_context(urma_device_t *device, uint32_t eid_index)
{
    return Invoke<&UrmaApi::urma_create_contextFn>(device, eid_index);
}

urma_status_t ds_urma_delete_context(urma_context_t *context)
{
    return Invoke<&UrmaApi::urma_delete_contextFn>(context);
}

urma_status_t ds_urma_set_context_opt(urma_context_t *context, urma_opt_name_t opt_name, const void *opt_value,
                                      size_t opt_len)
{
    return Invoke<&UrmaApi::urma_set_context_optFn>(context, opt_name, opt_value, opt_len);
}

urma_status_t ds_urma_user_ctl(urma_context_t *ctx, urma_user_ctl_in_t *in, urma_user_ctl_out_t *out)
{
    return Invoke<&UrmaApi::urma_user_ctlFn>(ctx, in, out);
}

urma_jfce_t *ds_urma_create_jfce(urma_context_t *context)
{
    return Invoke<&UrmaApi::urma_create_jfceFn>(context);
}

urma_status_t ds_urma_delete_jfce(urma_jfce_t *jfce)
{
    return Invoke<&UrmaApi::urma_delete_jfceFn>(jfce);
}

urma_jfc_t *ds_urma_create_jfc(urma_context_t *context, const urma_jfc_cfg_t *config)
{
    return Invoke<&UrmaApi::urma_create_jfcFn>(context, const_cast<urma_jfc_cfg_t *>(config));
}

urma_status_t ds_urma_delete_jfc(urma_jfc_t *jfc)
{
    return Invoke<&UrmaApi::urma_delete_jfcFn>(jfc);
}

urma_status_t ds_urma_rearm_jfc(urma_jfc_t *jfc, bool enable_events)
{
    return Invoke<&UrmaApi::urma_rearm_jfcFn>(jfc, enable_events);
}

urma_jfr_t *ds_urma_create_jfr(urma_context_t *context, const urma_jfr_cfg_t *config)
{
    return Invoke<&UrmaApi::urma_create_jfrFn>(context, const_cast<urma_jfr_cfg_t *>(config));
}

urma_status_t ds_urma_delete_jfr(urma_jfr_t *jfr)
{
    return Invoke<&UrmaApi::urma_delete_jfrFn>(jfr);
}

urma_jetty_t *ds_urma_create_jetty(urma_context_t *context, urma_jetty_cfg_t *config)
{
    return Invoke<&UrmaApi::urma_create_jettyFn>(context, config);
}

urma_status_t ds_urma_delete_jetty(urma_jetty_t *jetty)
{
    return Invoke<&UrmaApi::urma_delete_jettyFn>(jetty);
}

urma_status_t ds_urma_modify_jetty(urma_jetty_t *jetty, urma_jetty_attr_t *attr)
{
    return Invoke<&UrmaApi::urma_modify_jettyFn>(jetty, attr);
}

urma_target_seg_t *ds_urma_register_seg(urma_context_t *context, const urma_seg_cfg_t *config)
{
    return Invoke<&UrmaApi::urma_register_segFn>(context, const_cast<urma_seg_cfg_t *>(config));
}

int ds_urma_wait_jfc(urma_jfce_t *jfce, int max_events, int timeout_ms, urma_jfc_t **ev_jfc)
{
    return Invoke<&UrmaApi::urma_wait_jfcFn>(jfce, max_events, timeout_ms, ev_jfc);
}

int ds_urma_poll_jfc(urma_jfc_t *jfc, int max_cr, urma_cr_t *complete_records)
{
    return Invoke<&UrmaApi::urma_poll_jfcFn>(jfc, max_cr, complete_records);
}

#ifdef BONDP_HAS_DATAPATH_QUERY
bondp_port_id_t ds_bondp_get_cr_local_port_id(const urma_cr_t *cr)
{
    return Invoke<&UrmaApi::bondp_get_cr_local_port_idFn>(cr);
}
#endif

void ds_urma_ack_jfc(urma_jfc_t **ev_jfc, uint32_t *ack_cnt, int num)
{
    Invoke<&UrmaApi::urma_ack_jfcFn>(ev_jfc, ack_cnt, num);
}

urma_target_jetty_t *ds_urma_import_jetty(urma_context_t *context, urma_rjetty_t *remote_jetty,
                                          urma_token_t *token)
{
    return Invoke<&UrmaApi::urma_import_jettyFn>(context, remote_jetty, token);
}

urma_status_t ds_urma_unimport_jetty(urma_target_jetty_t *tjetty)
{
    return Invoke<&UrmaApi::urma_unimport_jettyFn>(tjetty);
}

urma_status_t ds_urma_get_rjetty(urma_jetty_t *jetty, urma_rjetty_t **rjetty, uint32_t *length)
{
    return Invoke<&UrmaApi::urma_get_rjettyFn>(jetty, rjetty, length);
}

void ds_urma_put_rjetty(urma_rjetty_t *rjetty)
{
    Invoke<&UrmaApi::urma_put_rjettyFn>(rjetty);
}

urma_status_t ds_urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad_wr)
{
    return Invoke<&UrmaApi::urma_post_jetty_send_wrFn>(jetty, wr, bad_wr);
}

urma_target_seg_t *ds_urma_import_seg(urma_context_t *context, urma_seg_t *seg, urma_token_t *token, int flags,
                                      urma_import_seg_flag_t import_flag)
{
    return Invoke<&UrmaApi::urma_import_segFn>(context, seg, token, flags, import_flag);
}

urma_status_t ds_urma_get_seg_ctx(urma_target_seg_t *tseg, urma_seg_t **seg, uint32_t *size)
{
    return Invoke<&UrmaApi::urma_get_seg_ctxFn>(tseg, seg, size);
}

void ds_urma_put_seg_ctx(urma_seg_t *seg)
{
    Invoke<&UrmaApi::urma_put_seg_ctxFn>(seg);
}

urma_status_t ds_urma_unregister_seg(urma_target_seg_t *seg)
{
    return Invoke<&UrmaApi::urma_unregister_segFn>(seg);
}

urma_status_t ds_urma_unimport_seg(urma_target_seg_t *seg)
{
    return Invoke<&UrmaApi::urma_unimport_segFn>(seg);
}

urma_status_t ds_urma_get_async_event(urma_context_t *context, urma_async_event_t *event)
{
    return Invoke<&UrmaApi::urma_get_async_eventFn>(context, event);
}

void ds_urma_ack_async_event(urma_async_event_t *event)
{
    Invoke<&UrmaApi::urma_ack_async_eventFn>(event);
}

urma_status_t ds_urma_start_perf(void)
{
    return Invoke<&UrmaApi::urma_start_perfFn>();
}

urma_status_t ds_urma_stop_perf(void)
{
    return Invoke<&UrmaApi::urma_stop_perfFn>();
}

urma_status_t ds_urma_get_perf_info(char *perf_buf, uint32_t *length)
{
    return Invoke<&UrmaApi::urma_get_perf_infoFn>(perf_buf, length);
}

#ifdef BUILD_PIPLN_H2D
// MLCacheDirect calls the C API directly. --wrap routes only its unresolved posts through the same table.
extern "C" {
#pragma GCC visibility push(hidden)
urma_status_t __wrap_urma_post_jfs_wr(urma_jfs_t *jfs, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    return Invoke<&UrmaApi::urma_post_jfs_wrFn>(jfs, wr, bad);
}

urma_status_t __wrap_urma_post_jfr_wr(urma_jfr_t *jfr, urma_jfr_wr_t *wr, urma_jfr_wr_t **bad)
{
    return Invoke<&UrmaApi::urma_post_jfr_wrFn>(jfr, wr, bad);
}

urma_status_t __wrap_urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad)
{
    return ds_urma_post_jetty_send_wr(jetty, wr, bad);
}

urma_status_t __wrap_urma_post_jetty_recv_wr(urma_jetty_t *jetty, urma_jfr_wr_t *wr, urma_jfr_wr_t **bad)
{
    return Invoke<&UrmaApi::urma_post_jetty_recv_wrFn>(jetty, wr, bad);
}
#pragma GCC visibility pop
}
#endif

// ============================================================================
// Mock URMA path: dev/CI without liburma.so / RDMA hardware.
// Uses a weak-symbol dispatch table (ds_urma_mock_dlopen_ops) to resolve
// ds_urma_* to in-process mock backend functions instead of calling dlsym.
// ============================================================================
#else  // USE_URMA_MOCK

#include "securec.h"

#include "datasystem/common/log/log.h"

struct UrmaMockDlopenOps {
    void *(*handle)();
    bool (*init)();
    void (*cleanup)();
    void *(*symbol)(const char *name);
};

extern "C" const UrmaMockDlopenOps *ds_urma_mock_dlopen_ops() __attribute__((weak));

namespace {
bool g_init = false;

const UrmaMockDlopenOps *GetMockOps()
{
    if (ds_urma_mock_dlopen_ops == nullptr) {
        LOG(ERROR) << "[UrmaDlopen] URMA_MOCK provider is not linked";
        return nullptr;
    }
    auto *ops = ds_urma_mock_dlopen_ops();
    if (ops == nullptr || ops->handle == nullptr || ops->init == nullptr || ops->cleanup == nullptr
        || ops->symbol == nullptr) {
        LOG(ERROR) << "[UrmaDlopen] URMA_MOCK provider ops are incomplete";
        return nullptr;
    }
    return ops;
}

bool EnsureMockUrmaDlopenInitialized()
{
    if (g_init) {
        return true;
    }
    auto *ops = GetMockOps();
    if (ops == nullptr) {
        return false;
    }
    LOG(INFO) << "[UrmaDlopen] URMA_MOCK mode: using mock dispatch table";
    if (!ops->init()) {
        LOG(ERROR) << "[UrmaDlopen] URMA_MOCK provider init failed";
        return false;
    }
    g_init = true;
    return true;
}

void *LoadUrmaSymbol(const char *name)
{
    if (!EnsureMockUrmaDlopenInitialized()) {
        return nullptr;
    }
    auto *ops = GetMockOps();
    if (ops == nullptr) {
        return nullptr;
    }
    auto *mockSym = ops->symbol(name);
    if (mockSym == nullptr) {
        LOG(ERROR) << "[UrmaDlopen] mock symbol not found: " << name;
    }
    return mockSym;
}

template <typename Fn>
Fn LoadFn(const char *name)
{
    void *sym = LoadUrmaSymbol(name);
    if (!sym) {
        return nullptr;
    }
    Fn fn = nullptr;
    int ret = memcpy_s(&fn, sizeof(Fn), &sym, sizeof(void *));
    if (ret != 0) {
        LOG(ERROR) << "[UrmaDlopen] memcpy_s failed while casting URMA symbol: " << ret;
        return nullptr;
    }
    return fn;
}

template <typename Ret, typename Fn, typename... Args>
Ret CallRet(const char *name, Ret fallback, Args... args)
{
    auto fn = LoadFn<Fn>(name);
    if (!fn) {
        return fallback;
    }
    return fn(args...);
}

template <typename Fn, typename... Args>
void CallVoid(const char *name, Args... args)
{
    auto fn = LoadFn<Fn>(name);
    if (!fn) {
        return;
    }
    fn(args...);
}

template <typename Fn, typename... Args>
void *CallPtr(const char *name, Args... args)
{
    auto fn = LoadFn<Fn>(name);
    if (!fn) {
        return nullptr;
    }
    return fn(args...);
}
}  // namespace

namespace datasystem {
namespace urma_dlopen {

bool Init()
{
    return EnsureMockUrmaDlopenInitialized();
}

bool IsAvailable()
{
    return g_init;
}

void Cleanup()
{
    auto *ops = GetMockOps();
    if (ops != nullptr) {
        ops->cleanup();
    }
    g_init = false;
}

}  // namespace urma_dlopen
}  // namespace datasystem

static constexpr urma_status_t kUrmaDlopenErrorStatus = static_cast<urma_status_t>(-1);

urma_status_t ds_urma_init(const urma_init_attr_t *attr)
{
    return CallRet< urma_status_t, decltype(&ds_urma_init)>(
        "urma_init", kUrmaDlopenErrorStatus, attr);
}

urma_status_t ds_urma_uninit(void)
{
    return CallRet< urma_status_t, decltype(&ds_urma_uninit)>("urma_uninit", kUrmaDlopenErrorStatus);
}

urma_status_t ds_urma_register_log_func(urma_log_cb_t log_cb)
{
    return CallRet< urma_status_t, decltype(&ds_urma_register_log_func)>(
        "urma_register_log_func", kUrmaDlopenErrorStatus, log_cb);
}

urma_status_t ds_urma_unregister_log_func(void)
{
    return CallRet< urma_status_t, decltype(&ds_urma_unregister_log_func)>(
        "urma_unregister_log_func", kUrmaDlopenErrorStatus);
}

urma_device_t **ds_urma_get_device_list(int *dev_num)
{
    return static_cast<urma_device_t **>(CallPtr<decltype(&ds_urma_get_device_list)>("urma_get_device_list", dev_num));
}

urma_device_t *ds_urma_get_device_by_name(char *name)
{
    return static_cast<urma_device_t *>(
        CallPtr<decltype(&ds_urma_get_device_by_name)>("urma_get_device_by_name", name));
}

urma_status_t ds_urma_query_device(urma_device_t *device, urma_device_attr_t *attr)
{
    return CallRet< urma_status_t, decltype(&ds_urma_query_device)>(
        "urma_query_device", kUrmaDlopenErrorStatus, device, attr);
}

urma_eid_info_t *ds_urma_get_eid_list(urma_device_t *device, uint32_t *eid_count)
{
    return static_cast<urma_eid_info_t *>(
        CallPtr<decltype(&ds_urma_get_eid_list)>("urma_get_eid_list", device, eid_count));
}

void ds_urma_free_eid_list(urma_eid_info_t *eid_list)
{
    CallVoid<decltype(&ds_urma_free_eid_list)>("urma_free_eid_list", eid_list);
}

urma_context_t *ds_urma_create_context(urma_device_t *device, uint32_t eid_index)
{
    return static_cast<urma_context_t *>(
        CallPtr<decltype(&ds_urma_create_context)>("urma_create_context", device, eid_index));
}

urma_status_t ds_urma_delete_context(urma_context_t *context)
{
    return CallRet< urma_status_t, decltype(&ds_urma_delete_context)>(
        "urma_delete_context", kUrmaDlopenErrorStatus, context);
}

urma_status_t ds_urma_set_context_opt(urma_context_t *context, urma_opt_name_t opt_name, const void *opt_value,
                                      size_t opt_len)
{
    return CallRet< urma_status_t, decltype(&ds_urma_set_context_opt)>(
        "urma_set_context_opt", kUrmaDlopenErrorStatus, context, opt_name, opt_value, opt_len);
}

urma_status_t ds_urma_user_ctl(urma_context_t *ctx, urma_user_ctl_in_t *in, urma_user_ctl_out_t *out)
{
    return CallRet< urma_status_t, decltype(&ds_urma_user_ctl)>(
        "urma_user_ctl", kUrmaDlopenErrorStatus, ctx, in, out);
}

urma_jfce_t *ds_urma_create_jfce(urma_context_t *context)
{
    return static_cast<urma_jfce_t *>(CallPtr<decltype(&ds_urma_create_jfce)>("urma_create_jfce", context));
}

urma_status_t ds_urma_delete_jfce(urma_jfce_t *jfce)
{
    return CallRet< urma_status_t, decltype(&ds_urma_delete_jfce)>(
        "urma_delete_jfce", kUrmaDlopenErrorStatus, jfce);
}

urma_jfc_t *ds_urma_create_jfc(urma_context_t *context, const urma_jfc_cfg_t *config)
{
    return static_cast<urma_jfc_t *>(CallPtr<decltype(&ds_urma_create_jfc)>("urma_create_jfc", context, config));
}

urma_status_t ds_urma_delete_jfc(urma_jfc_t *jfc)
{
    return CallRet< urma_status_t, decltype(&ds_urma_delete_jfc)>(
        "urma_delete_jfc", kUrmaDlopenErrorStatus, jfc);
}

urma_status_t ds_urma_rearm_jfc(urma_jfc_t *jfc, bool enable_events)
{
    return CallRet< urma_status_t, decltype(&ds_urma_rearm_jfc)>(
        "urma_rearm_jfc", kUrmaDlopenErrorStatus, jfc, enable_events);
}

urma_jfr_t *ds_urma_create_jfr(urma_context_t *context, const urma_jfr_cfg_t *config)
{
    return static_cast<urma_jfr_t *>(CallPtr<decltype(&ds_urma_create_jfr)>("urma_create_jfr", context, config));
}

urma_status_t ds_urma_delete_jfr(urma_jfr_t *jfr)
{
    return CallRet< urma_status_t, decltype(&ds_urma_delete_jfr)>(
        "urma_delete_jfr", kUrmaDlopenErrorStatus, jfr);
}

urma_jetty_t *ds_urma_create_jetty(urma_context_t *context, urma_jetty_cfg_t *config)
{
    return static_cast<urma_jetty_t *>(CallPtr<decltype(&ds_urma_create_jetty)>("urma_create_jetty", context, config));
}

urma_status_t ds_urma_delete_jetty(urma_jetty_t *jetty)
{
    return CallRet< urma_status_t, decltype(&ds_urma_delete_jetty)>(
        "urma_delete_jetty", kUrmaDlopenErrorStatus, jetty);
}

urma_status_t ds_urma_modify_jetty(urma_jetty_t *jetty, urma_jetty_attr_t *attr)
{
    return CallRet< urma_status_t, decltype(&ds_urma_modify_jetty)>(
        "urma_modify_jetty", kUrmaDlopenErrorStatus, jetty, attr);
}

urma_target_seg_t *ds_urma_register_seg(urma_context_t *context, const urma_seg_cfg_t *config)
{
    return static_cast<urma_target_seg_t *>(
        CallPtr<decltype(&ds_urma_register_seg)>("urma_register_seg", context, config));
}

int ds_urma_wait_jfc(urma_jfce_t *jfce, int max_events, int timeout_ms, urma_jfc_t **ev_jfc)
{
    return CallRet< int, decltype(&ds_urma_wait_jfc)>(
        "urma_wait_jfc", -1, jfce, max_events, timeout_ms, ev_jfc);
}

int ds_urma_poll_jfc(urma_jfc_t *jfc, int max_cr, urma_cr_t *complete_records)
{
    return CallRet< int, decltype(&ds_urma_poll_jfc)>(
        "urma_poll_jfc", -1, jfc, max_cr, complete_records);
}

#ifdef BONDP_HAS_DATAPATH_QUERY
bondp_port_id_t ds_bondp_get_cr_local_port_id(const urma_cr_t *cr)
{
    return CallRet<bondp_port_id_t, decltype(&ds_bondp_get_cr_local_port_id)>(
        "bondp_get_cr_local_port_id", bondp_port_id_t{}, cr);
}
#endif

void ds_urma_ack_jfc(urma_jfc_t **ev_jfc, uint32_t *ack_cnt, int num)
{
    CallVoid<decltype(&ds_urma_ack_jfc)>("urma_ack_jfc", ev_jfc, ack_cnt, num);
}

urma_target_jetty_t *ds_urma_import_jetty(urma_context_t *context, urma_rjetty_t *remote_jetty,
                                          urma_token_t *token)
{
    return static_cast<urma_target_jetty_t *>(
        CallPtr<decltype(&ds_urma_import_jetty)>("urma_import_jetty", context, remote_jetty, token));
}

urma_status_t ds_urma_unimport_jetty(urma_target_jetty_t *tjetty)
{
    return CallRet< urma_status_t, decltype(&ds_urma_unimport_jetty)>(
        "urma_unimport_jetty", kUrmaDlopenErrorStatus, tjetty);
}

urma_status_t ds_urma_get_rjetty(urma_jetty_t *jetty, urma_rjetty_t **rjetty, uint32_t *length)
{
    return CallRet< urma_status_t, decltype(&ds_urma_get_rjetty)>(
        "urma_get_rjetty", kUrmaDlopenErrorStatus, jetty, rjetty, length);
}

void ds_urma_put_rjetty(urma_rjetty_t *rjetty)
{
    CallVoid<decltype(&ds_urma_put_rjetty)>("urma_put_rjetty", rjetty);
}

urma_status_t ds_urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad_wr)
{
    return CallRet< urma_status_t, decltype(&ds_urma_post_jetty_send_wr)>(
        "urma_post_jetty_send_wr", kUrmaDlopenErrorStatus, jetty, wr, bad_wr);
}

urma_target_seg_t *ds_urma_import_seg(urma_context_t *context, urma_seg_t *seg, urma_token_t *token, int flags,
                                      urma_import_seg_flag_t import_flag)
{
    return static_cast<urma_target_seg_t *>(
        CallPtr<decltype(&ds_urma_import_seg)>("urma_import_seg", context, seg, token, flags, import_flag));
}

urma_status_t ds_urma_get_seg_ctx(urma_target_seg_t *tseg, urma_seg_t **seg, uint32_t *size)
{
    return CallRet< urma_status_t, decltype(&ds_urma_get_seg_ctx)>(
        "urma_get_seg_ctx", kUrmaDlopenErrorStatus, tseg, seg, size);
}

void ds_urma_put_seg_ctx(urma_seg_t *seg)
{
    CallVoid<decltype(&ds_urma_put_seg_ctx)>("urma_put_seg_ctx", seg);
}

urma_status_t ds_urma_unregister_seg(urma_target_seg_t *seg)
{
    return CallRet< urma_status_t, decltype(&ds_urma_unregister_seg)>(
        "urma_unregister_seg", kUrmaDlopenErrorStatus, seg);
}

urma_status_t ds_urma_unimport_seg(urma_target_seg_t *seg)
{
    return CallRet< urma_status_t, decltype(&ds_urma_unimport_seg)>(
        "urma_unimport_seg", kUrmaDlopenErrorStatus, seg);
}

urma_status_t ds_urma_get_async_event(urma_context_t *context, urma_async_event_t *event)
{
    return CallRet< urma_status_t, decltype(&ds_urma_get_async_event)>(
        "urma_get_async_event", kUrmaDlopenErrorStatus, context, event);
}

void ds_urma_ack_async_event(urma_async_event_t *event)
{
    CallVoid<decltype(&ds_urma_ack_async_event)>("urma_ack_async_event", event);
}

urma_status_t ds_urma_start_perf(void)
{
    return CallRet< urma_status_t, decltype(&ds_urma_start_perf)>(
        "urma_start_perf", kUrmaDlopenErrorStatus);
}

urma_status_t ds_urma_stop_perf(void)
{
    return CallRet< urma_status_t, decltype(&ds_urma_stop_perf)>(
        "urma_stop_perf", kUrmaDlopenErrorStatus);
}

urma_status_t ds_urma_get_perf_info(char *perf_buf, uint32_t *length)
{
    return CallRet< urma_status_t, decltype(&ds_urma_get_perf_info)>(
        "urma_get_perf_info", kUrmaDlopenErrorStatus, perf_buf, length);
}

#endif  // USE_URMA_MOCK
