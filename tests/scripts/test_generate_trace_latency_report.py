#!/usr/bin/env python3
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import contextlib
import io
import re
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from scripts import generate_trace_latency_report as report

US_PER_MS = 1000
TRACE_ID = "getBuffer-25487-00004775;117c5c4a91c7"
LOG_TIME = "2026-07-18 19:20:03.150000"
SDK_DURATION_US = 9000
WORKER_ACCESS_END = "2026-07-18 19:20:03.149000"
WORKER_DURATION_US = 6000
REQUEST_DELAY_MS = "2.0"
CLIENT_REQ_FRAMEWORK_US = 100
NETWORK_RESIDUAL_US = 292
MASTER_SERVER_REQ_QUEUE_US = 20
MASTER_SERVER_EXEC_US = 7500
OTHER_SERVER_REQ_QUEUE_US = 300
OTHER_SERVER_EXEC_US = 9000
LEGACY_SERVER_REQ_QUEUE_US = 80
LEGACY_SERVER_EXEC_US = 7000
LEGACY_SERVER_RSP_QUEUE_US = 60
MASTER_PROC_MS = (MASTER_SERVER_REQ_QUEUE_US + MASTER_SERVER_EXEC_US) / US_PER_MS
QUERY_META = "datasystem.master.MasterOCService.QueryMeta"
CREATE_META = "datasystem.master.MasterOCService.CreateMeta"
REMOVE_META = "datasystem.master.MasterOCService.RemoveMeta"
GET_OBJECT_REMOTE = "datasystem.WorkerWorkerOCService.GetObjectRemote"
STACKED_SERIES = re.compile(r"\{name:'([^']+)',type:'bar',stack:'s',data:\[([^\]]*)\]")


def _brpc_slow_log(method, server_req_queue_us, server_exec_us, network_us=NETWORK_RESIDUAL_US):
    """Return one BRPC slow-log line, laid out as brpc_perf_trace.h prints it."""
    return (
        f"[BRPC_RPC_FRAMEWORK_SLOW] trace_id={TRACE_ID} method={method} "
        f"framework_us={server_req_queue_us + server_exec_us} e2e_us=8012 "
        f"client_req_framework_us={CLIENT_REQ_FRAMEWORK_US} remote_processing_us=7600 "
        f"server_req_queue_us={server_req_queue_us} server_exec_us={server_exec_us} "
        f"network_residual_us={network_us} cntl_timeout_ms=20 cntl_deadline_us=20000 "
        "cntl_error_code=0 ds_error_code=0 cntl_failed=0 resp_attachment_bytes=0 "
        "ClientSend=1000000 ClientRecv=1700000 ServerSend=1690000 ServerRecv=1010000 tid=12345"
    )


MASTER_QUERY_META_SLOW_LOG = _brpc_slow_log(QUERY_META, MASTER_SERVER_REQ_QUEUE_US, MASTER_SERVER_EXEC_US)
MASTER_CREATE_META_SLOW_LOG = _brpc_slow_log(CREATE_META, MASTER_SERVER_REQ_QUEUE_US, MASTER_SERVER_EXEC_US)
# A call that never reached a handler carries no server timing.
UNTIMED_MASTER_SLOW_LOG = _brpc_slow_log(QUERY_META, 0, 0)
OTHER_MASTER_RPC_SLOW_LOG = _brpc_slow_log(REMOVE_META, OTHER_SERVER_REQ_QUEUE_US, OTHER_SERVER_EXEC_US)
REMOTE_WORKER_SLOW_LOG = _brpc_slow_log(GET_OBJECT_REMOTE, OTHER_SERVER_REQ_QUEUE_US, OTHER_SERVER_EXEC_US)

# Layout of the retired ZMQ transport, which also logged the response-side queue fields.
LEGACY_ZMQ_SLOW_LOG = (
    f"[ZMQ_RPC_FRAMEWORK_SLOW] trace_id={TRACE_ID} framework_us=7140 e2e_us=8012 "
    f"client_req_framework_us={CLIENT_REQ_FRAMEWORK_US} remote_processing_us=7600 "
    "client_rsp_framework_us=120 "
    f"server_req_queue_us={LEGACY_SERVER_REQ_QUEUE_US} server_exec_us={LEGACY_SERVER_EXEC_US} "
    f"server_rsp_queue_us={LEGACY_SERVER_RSP_QUEUE_US} "
    f"network_residual_us={NETWORK_RESIDUAL_US}"
)


def _build_trace(operation, messages):
    timestamp = datetime.fromisoformat(LOG_TIME)
    sdk = [{"trace_id": TRACE_ID, "operation": operation, "duration_us": SDK_DURATION_US, "status": 0,
            "ts": timestamp, "size": 0, "host": "", "pidtid": ""}]
    worker_info = {TRACE_ID: [{"ts": timestamp, "source": "worker", "message": m} for m in messages]}
    return report.build_traces(sdk, [], worker_info, {})[TRACE_ID]


def _render_report(messages):
    """Write one SDK access record, one Worker access record and the Worker info lines, then render."""
    with tempfile.TemporaryDirectory() as tmp:
        sdk_log = Path(tmp, "ds_client_access.log")
        worker_log = Path(tmp, "worker.log")
        output = Path(tmp, "report.html")
        sdk_log.write_text(
            f"{LOG_TIME} | I | access_recorder | client-host | 100-200 | {TRACE_ID} | x | 0 "
            f"| DS_KV_CLIENT_GET | {SDK_DURATION_US} | 1024\n", encoding="utf-8")
        worker_log.write_text(
            f"{WORKER_ACCESS_END} | I | access_recorder | worker-host | 300 | {TRACE_ID} | x | 0 "
            f"| DS_WORKER_GET | {WORKER_DURATION_US} | 1024\n"
            + "".join(f"{LOG_TIME} | I | worker | worker-host | 300 | {TRACE_ID} | x | filler "
                      f"| jingpai | {message}\n" for message in messages), encoding="utf-8")
        with contextlib.redirect_stdout(io.StringIO()):
            report.generate_report(str(sdk_log), str(worker_log), str(output))
        return output.read_text(encoding="utf-8")


def _stacked_series(html):
    """Return the GET chart's series: the GET and SET charts reuse series names, so keep the first occurrence."""
    series = {}
    for name, data in STACKED_SERIES.findall(html):
        series.setdefault(name, data)
    return series


class RpcSlowLogSegmentationTest(unittest.TestCase):
    def test_master_slow_log_fills_get_breakdown(self):
        t = _build_trace("DS_KV_CLIENT_GET", [MASTER_QUERY_META_SLOW_LOG])
        self.assertEqual(t["master_proc_ms"], MASTER_PROC_MS)
        self.assertEqual(t["client_queuing_ms"], CLIENT_REQ_FRAMEWORK_US / US_PER_MS)
        self.assertEqual(t["server_queue_wait_ms"], MASTER_SERVER_REQ_QUEUE_US / US_PER_MS)
        self.assertEqual(t["network_ms"], NETWORK_RESIDUAL_US / US_PER_MS)

    def test_master_slow_log_fills_set_master_processing(self):
        t = _build_trace("DS_KV_CLIENT_SET", [MASTER_CREATE_META_SLOW_LOG])
        self.assertEqual(t["master_proc_ms"], MASTER_PROC_MS)

    def test_slow_logs_of_other_rpcs_do_not_feed_master_processing(self):
        t = _build_trace("DS_KV_CLIENT_GET",
                         [OTHER_MASTER_RPC_SLOW_LOG, MASTER_QUERY_META_SLOW_LOG, REMOTE_WORKER_SLOW_LOG])
        self.assertEqual(t["master_proc_ms"], MASTER_PROC_MS)
        self.assertEqual(t["network_ms"], NETWORK_RESIDUAL_US / US_PER_MS)

    def test_slow_log_of_other_rpc_alone_leaves_breakdown_empty(self):
        t = _build_trace("DS_KV_CLIENT_GET", [REMOTE_WORKER_SLOW_LOG])
        self.assertIsNone(t["master_proc_ms"])
        self.assertIsNone(t["network_ms"])

    def test_master_slow_log_without_method_is_ignored(self):
        line = MASTER_QUERY_META_SLOW_LOG.replace(f"method={QUERY_META} ", "")
        t = _build_trace("DS_KV_CLIENT_GET", [line])
        self.assertIsNone(t["master_proc_ms"])
        self.assertIsNone(t["client_queuing_ms"])
        self.assertIsNone(t["network_ms"])

    def test_untimed_master_call_does_not_hide_the_timed_one(self):
        t = _build_trace("DS_KV_CLIENT_GET", [MASTER_QUERY_META_SLOW_LOG, UNTIMED_MASTER_SLOW_LOG])
        self.assertEqual(t["master_proc_ms"], MASTER_PROC_MS)

    def test_legacy_zmq_slow_log_is_still_parsed(self):
        t = _build_trace("DS_KV_CLIENT_GET", [LEGACY_ZMQ_SLOW_LOG])
        master_proc_us = LEGACY_SERVER_REQ_QUEUE_US + LEGACY_SERVER_EXEC_US + LEGACY_SERVER_RSP_QUEUE_US
        self.assertEqual(t["master_proc_ms"], master_proc_us / US_PER_MS)
        self.assertEqual(t["client_queuing_ms"], CLIENT_REQ_FRAMEWORK_US / US_PER_MS)
        self.assertEqual(t["network_ms"], NETWORK_RESIDUAL_US / US_PER_MS)

    def test_missing_slow_log_leaves_breakdown_empty(self):
        t = _build_trace("DS_KV_CLIENT_GET", ["[Get] Receive object from worker"])
        self.assertIsNone(t["master_proc_ms"])
        self.assertIsNone(t["client_queuing_ms"])
        self.assertIsNone(t["network_ms"])


class RpcSlowLogInReportTest(unittest.TestCase):
    def test_request_delay_is_stacked_even_when_the_slow_log_exists(self):
        series = _stacked_series(_render_report([MASTER_QUERY_META_SLOW_LOG]))
        self.assertEqual(series["Req Delay"], REQUEST_DELAY_MS)
        for name in ("Client Queuing", "Network", "Server Queue"):
            self.assertNotIn(name, series)

    def test_master_rpc_is_attributed_from_worker_log_lines(self):
        html = _render_report([REMOTE_WORKER_SLOW_LOG, MASTER_QUERY_META_SLOW_LOG])
        self.assertEqual(_stacked_series(html)["Master Proc"], "7.52")
        self.assertIn('<td class="n">0.10</td><td class="n">0.29</td><td class="n">0.02</td>', html)

    def test_zero_queue_and_network_values_still_render_the_top_n_row(self):
        # The master's request queue is often 0us, and the report drops a 0 part of the breakdown.
        line = _brpc_slow_log(QUERY_META, 0, MASTER_SERVER_EXEC_US, network_us=0)
        html = _render_report([line])
        self.assertEqual(_stacked_series(html)["Master Proc"], "7.5")
        self.assertIn('<td class="n">0.10</td><td class="n">-</td><td class="n">-</td>', html)


if __name__ == "__main__":
    unittest.main()
