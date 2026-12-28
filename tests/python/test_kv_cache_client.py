# Copyright (c) Huawei Technologies Co., Ltd. 2022. All rights reserved.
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

"""
State cache client python interface Test.
"""
from __future__ import absolute_import
import os
import random
import json
import time
import unittest
import pickle
import ctypes
import struct

from yr.datasystem.object_client import WriteMode, ObjectClient
from yr.datasystem.kv_client import KVClient, ExistenceOpt
from yr.datasystem.util import Context

is_torch_exist = True
try:
    import torch
except ImportError:
    is_torch_exist = False

HEADER_FMT = "<I"
HEADER_SIZE = struct.calcsize(HEADER_FMT)
ENTRY_FMT = "<II"
ENTRY_SIZE = struct.calcsize(ENTRY_FMT)


def serialize(obj):
    buffers = []
    meta = pickle.dumps(obj, buffer_callback=buffers.append, protocol=pickle.HIGHEST_PROTOCOL)
    return [memoryview(meta), *[memoryview(b) for b in buffers]]


def deserialize(items):
    meta = items[0]
    buffers = [memoryview(b) for b in items[1:]]
    return pickle.loads(meta, buffers=buffers)


def calc_packed_size(items):
    return HEADER_SIZE + len(items) * ENTRY_SIZE + sum(len(bytes(item)) for item in items)


def pack_into(target, items):
    mv = memoryview(target)
    header_data = struct.pack(HEADER_FMT, len(items))
    mv[:len(header_data)] = header_data

    entry_offset = HEADER_SIZE
    payload_offset = HEADER_SIZE + len(items) * ENTRY_SIZE

    for item in items:
        entry_data = struct.pack(ENTRY_FMT, payload_offset, item.nbytes)

        mv[entry_offset:entry_offset + ENTRY_SIZE] = entry_data
        mv[payload_offset:payload_offset + item.nbytes] = item.cast('B')

        entry_offset += ENTRY_SIZE
        payload_offset += item.nbytes


def unpack_from(source):
    mv = memoryview(source)
    item_count = struct.unpack_from(HEADER_FMT, mv, 0)[0]
    offsets = []
    for i in range(item_count):
        offset, length = struct.unpack_from(ENTRY_FMT, mv, HEADER_SIZE + i * ENTRY_SIZE)
        offsets.append((offset, length))
    return [mv[offset:offset + length] for offset, length in offsets]


class TestKVClientMethods(unittest.TestCase):
    """
    Features: State cache client python interface test.
    """
    host = ""
    port = 0

    @staticmethod
    def random_str(slen=10):
        """
        Features: Generate a random string for test.
        """
        seed = "1234567890abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!@#%^*()_+=-"
        sa = []
        for _ in range(slen):
            sa.append(random.choice(seed))
        return ''.join(sa)

    @classmethod
    def setUpClass(cls):
        root_dir = os.path.dirname(os.path.abspath('..'))
        worker_env_path = os.path.join(root_dir, 'output', 'datasystem', 'service', 'worker_config.json')
        with open(worker_env_path, "r") as f:
            config = json.load(f)

        work_address = config.get("worker_address", {})
        work_addr = work_address.get("value")
        cls.host, cls.port = work_addr.split(":")
        cls.port = int(cls.port)

    @unittest.skipUnless(is_torch_exist, "Run when dependency is exist")
    def test_mcreate_mset_zero_copy(self):
        Context.set_trace_id("test_mcreate_mset_zero_copy")
        client = KVClient(self.host, self.port)
        client.init()

        data = {
            "name": "sensor_1",
            "age": "12",
            "raw_data": torch.tensor([1, 2, 3], dtype=torch.int64),
            "weights": torch.tensor([0.5, 0.8], dtype=torch.float64)
        }

        items = serialize(data)
        packed_size = calc_packed_size(items)
        key = "zero_copy_test_key"

        buffers = client.mcreate([key], [packed_size], WriteMode.NONE_L2_CACHE, 60)
        self.assertEqual(len(buffers), 1)

        target_svb = buffers[0]
        write_view = target_svb.MutableData()
        pack_into(write_view, items)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers([key])
        self.assertEqual(len(retrieved_buffers), 1)

        read_view = retrieved_buffers[0]
        items_restored = unpack_from(read_view)
        restored_data = deserialize(items_restored)

        self.assertEqual(restored_data["name"], data["name"])
        self.assertTrue(torch.equal(restored_data["raw_data"], data["raw_data"]))
        self.assertTrue(torch.allclose(restored_data["weights"], data["weights"]))

        client.delete([key])

    def test_mcreate_mset_mget_basic(self):
        Context.set_trace_id("test_mcreate_mset_mget_basic")
        client = KVClient(self.host, self.port)
        client.init()

        keys = ["key1", "key2"]
        sizes = [100, 200]
        ttl_second = 1

        buffers = client.mcreate(keys, sizes, WriteMode.NONE_L2_CACHE, ttl_second)
        self.assertEqual(len(buffers), len(keys))

        self.assertEqual(buffers[0].GetSize(), 100)
        self.assertEqual(buffers[1].GetSize(), 200)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers(keys)
        self.assertEqual(len(retrieved_buffers), len(keys))

        self.assertEqual(retrieved_buffers[0].GetSize(), 100)
        self.assertEqual(retrieved_buffers[1].GetSize(), 200)

        # Test: Fail to get after the TTL expires
        time.sleep(1.1)
        with self.assertRaises(RuntimeError):
            client.get_buffers(keys)

    def test_state_init_by_env(self):
        """
        Features: Success to init state client test.
        """
        Context.set_trace_id("test_state_init_by_env")
        os.environ['DATASYSTEM_HOST'] = self.host
        os.environ['DATASYSTEM_PORT'] = str(self.port)
        client = KVClient(host="", port=0, connect_timeout_ms=5000)
        client.init()

    def test_state_set_succeed(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_succeed")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        client1.set(key1, val1, param1)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2)

    @unittest.skip("redis server problem")
    def test_state_set_l2_cache_succeed(self):
        """
        Features: Success to set a data cache and async send to L2 cache test.
        """
        Context.set_trace_id("test_state_set_l2_cache_succeed")
        key1 = "key1"
        val1 = "value1"
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.WRITE_THROUGH_L2_CACHE
        client1.set(key1, val1, param1)

        key2 = "key2"
        val2 = "value2"
        param2 = WriteMode.WRITE_BACK_L2_CACHE
        client1.set(key2, val2, param2)

    def test_state_set_ttl(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_ttl")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        ttl_second = 1
        client1.set(key1, val1, param1, ttl_second)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2, ttl_second)
        self.assertEqual(client1.get([key1, key2], True), [val1, val2])
        time.sleep(2)
        with self.assertRaises(RuntimeError):
            client1.get([key1, key2], True)

    def test_state_set_ttl_invalid_args(self):
        """
        Features: Success to set a data cache test.
        """
        Context.set_trace_id("test_state_set_ttl_invalid_args")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE

        with self.assertRaises(TypeError):
            client1.set(key1, val1, param1, -1)
        with self.assertRaises(TypeError):
            client1.set(key1, val1, param1, 4294967296)

        ttl_second = 4294967295
        client1.set(key1, val1, param1, ttl_second)
        time.sleep(2)
        self.assertEqual(client1.get([key1], True), [val1])

    def test_state_set_failed(self):
        """
        Features: Fail to set a data cache test.
        """
        Context.set_trace_id("test_state_set_failed")
        key1 = ''
        val1 = self.random_str(20)
        key2 = self.random_str()
        val2 = ''
        client = KVClient(self.host, self.port)
        client.init()
        self.assertRaisesRegex(RuntimeError, "The objectKey should not be empty.", client.set, key1, val1)
        self.assertRaisesRegex(RuntimeError, "The dataSize value should be bigger than zero.", client.set, key2, val2)

    def test_append_get_roundtrip(self):
        """
        Features: Success to append suffixes to a key and read the joined value back.
        """
        Context.set_trace_id("test_append_get_roundtrip")
        key = self.random_str()
        val1 = self.random_str(20)
        val2 = self.random_str(30)
        val3 = self.random_str(10)
        client = KVClient(self.host, self.port, enable_local_cache=False)
        client.init()
        client.append(key, val1)
        client.append(key, val2, write_mode=WriteMode.NONE_L2_CACHE_EVICT)
        client.append(key, val3, ttl_second=60)
        self.assertEqual(client.get([key], True), [val1 + val2 + val3])
        client.delete([key])

    def test_append_bytes_roundtrip(self):
        """
        Features: Success to append bytes values and read them back.
        """
        Context.set_trace_id("test_append_bytes_roundtrip")
        key = self.random_str()
        val1 = self.random_str(16).encode()
        val2 = bytes(bytearray(range(32)))
        client = KVClient(self.host, self.port, enable_local_cache=False)
        client.init()
        client.append(key, val1, initial_capacity_bytes=1024)
        client.append(key, val2)
        self.assertEqual(client.get([key]), [val1 + val2])
        client.delete([key])

    def test_append_out_of_range(self):
        """
        Features: Fail to append when the suffix exceeds max_total_size_bytes.
        """
        Context.set_trace_id("test_append_out_of_range")
        key = self.random_str()
        val1 = self.random_str(10)
        val2 = self.random_str(20)
        client = KVClient(self.host, self.port, enable_local_cache=False)
        client.init()
        client.append(key, val1, max_total_size_bytes=15)
        with self.assertRaises(RuntimeError):
            client.append(key, val2)
        client.delete([key])

    def test_append_invalid_args(self):
        """
        Features: Fail to append with invalid key, empty val or wrong type.
        """
        Context.set_trace_id("test_append_invalid_args")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port, enable_local_cache=False)
        client.init()
        with self.assertRaises(RuntimeError) as err:
            client.append('', val)
        self.assertRegex(str(err.exception), "empty objectKey|objectKey should not be empty")
        with self.assertRaisesRegex(RuntimeError, "Append suffix is empty"):
            client.append(key, '')
        with self.assertRaises(TypeError):
            client.append(key, 12345)
        with self.assertRaises(TypeError):
            client.append(key, val, ttl_second="60")
        with self.assertRaisesRegex(ValueError, "append only supports"):
            client.append(key, val, write_mode=WriteMode.WRITE_THROUGH_L2_CACHE)

    def test_append_local_cache_unsupported(self):
        """
        Features: Fail to append when the local cache mode is enabled.
        """
        Context.set_trace_id("test_append_local_cache_unsupported")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        with self.assertRaisesRegex(RuntimeError, "Append requires routed mode"):
            client.append(key, val)

    def test_transport_protocols_validation(self):
        """
        Features: Validate transport_protocols input shape before native client construction.
        """
        from yr.datasystem.object_client import ClientTransportProtocol, validate_transport_protocols

        self.assertEqual(validate_transport_protocols(None), [])
        self.assertEqual(validate_transport_protocols([]), [])
        self.assertEqual(
            validate_transport_protocols([ClientTransportProtocol.TCP, ClientTransportProtocol.URMA]),
            [ClientTransportProtocol.TCP.value, ClientTransportProtocol.URMA.value],
        )
        with self.assertRaises(TypeError):
            validate_transport_protocols("TCP")
        with self.assertRaises(TypeError):
            validate_transport_protocols(["TCP"])
        with self.assertRaisesRegex(ValueError, "more than 2"):
            validate_transport_protocols(
                [ClientTransportProtocol.TCP, ClientTransportProtocol.URMA, ClientTransportProtocol.TCP]
            )
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate_transport_protocols([ClientTransportProtocol.TCP, ClientTransportProtocol.TCP])

    def test_state_get_read_only_buffers(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers.
        """
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(1_000_000)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        read_only_buffers = client.get_read_only_buffers(key_list)
        views = [buffer.immutable_data() for buffer in read_only_buffers]
        for i, mem_view in enumerate(views):
            read_only_buffers[i].rlatch()
            self.assertEqual(val_list[i].encode(), mem_view.tobytes())
            read_only_buffers[i].unrlatch()

    def test_state_get_read_only_buffers_with_latch(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers with latch.
        """
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(1_000_000)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        read_only_buffers = client.get_read_only_buffers(key_list)
        views = [buffer.immutable_data(with_latch=True) for buffer in read_only_buffers]
        for i, mem_view in enumerate(views):
            self.assertEqual(val_list[i].encode(), mem_view.tobytes())

    def test_state_get_read_only_buffers_latch_fail(self):
        """
        Features: Success to get read only buffers and then get memory view from the buffers with latch.
        Before that, object client get a buffer and wlatch.
        """
        key_list = [self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(1_000_000)]
        oc_client = ObjectClient(self.host, self.port)
        oc_client.init()
        client = KVClient(self.host, self.port)
        client.init()

        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        rw_buffers = oc_client.get([key_list[0], key_list[1]], timeout_ms=1000)

        # small element case.
        read_only_buffers = client.get_read_only_buffers(key_list)
        mem_view = read_only_buffers[0].immutable_data(with_latch=True, timeout_sec=1)
        self.assertEqual(mem_view.tobytes(), val_list[0].encode())

        # big element case.
        rw_buffers[1].wlatch(timeout_sec=1)
        read_only_buffers = client.get_read_only_buffers(key_list)
        is_runtime_error = False
        try:
            read_only_buffers[1].immutable_data(with_latch=True, timeout_sec=1)
        except RuntimeError:
            is_runtime_error = True
        self.assertTrue(is_runtime_error)
        rw_buffers[1].unwlatch()
        mem_view = read_only_buffers[1].immutable_data(with_latch=True, timeout_sec=1)
        self.assertEqual(mem_view.tobytes(), val_list[1].encode())

    def test_state_get_succeed(self):
        """
        Features: Success to get a data cache test.
        """
        Context.set_trace_id("test_state_get_succeed")
        key_list = [self.random_str(), self.random_str(), self.random_str()]
        val_list = [self.random_str(20), self.random_str(20), self.random_str(20)]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key_list[0], val_list[0])
        client.set(key_list[1], val_list[1])
        client.set(key_list[2], val_list[2])
        self.assertEqual(client.get(key_list, True), val_list)

    def test_state_get_failed(self):
        """
        Features: Fail to get a data cache test.
        """
        Context.set_trace_id("test_state_get_failed")
        key1 = self.random_str()
        val1 = self.random_str()
        key2 = self.random_str()
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key1, val1)
        self.assertEqual(client.get([key1], True), [val1])
        self.assertRaisesRegex(RuntimeError, "Cannot get objects from worker", client.get, [key2], False)
        self.assertEqual(client.get([key1, key2], True), [val1, None])
        self.assertEqual(client.get([key1, key2], False), [val1.encode(), None])

    def test_state_del_succeed(self):
        """
        Features: Success to delete a data cache test.
        """
        Context.set_trace_id("test_state_del_succeed")
        key1 = self.random_str()
        key2 = self.random_str()
        key3 = self.random_str()
        key_list = [key1, key2, key3]
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key1, '33')
        client.set(key2, '44')
        client.set(key3, '55')
        self.assertEqual(client.get(key_list, True), ['33', '44', '55'])
        self.assertEqual(client.delete(key_list), [])

    def test_state_del_failed(self):
        """
        Features: Fail to delete a data cache test.
        """
        Context.set_trace_id("test_state_del_failed")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        client.set(key, val)
        self.assertEqual(client.get([key], True), [val])
        self.assertEqual(client.delete([key]), [])
        self.assertEqual(client.delete([key]), [])

    def test_set_value(self):
        """
        Features: Set value without key.
        """
        Context.set_trace_id("test_set_value")
        client = KVClient(self.host, self.port)
        client.init()
        val = "qqqqq"
        key = client.set_value(val)
        self.assertEqual(client.get([key], True), [val])

    def test_mset_values(self):
        """
        Feature: Test mset values.
        """
        Context.set_trace_id("test_m_set_value")
        client1 = KVClient(self.host, self.port)
        client2 = KVClient(self.host, self.port)
        client1.init()
        client2.init()

        key_num = 10
        key_list = [self.random_str(15) for _ in range(key_num)]
        val_list1 = [self.random_str(20) for _ in range(key_num)]
        write_mode = WriteMode.NONE_L2_CACHE
        existence_opt = ExistenceOpt.NONE
        self.assertEqual(client1.mset(key_list, val_list1, write_mode, 0, existence_opt), [])
        get_vals1 = client2.get(key_list, True)
        self.assertListEqual(val_list1, get_vals1)

        val_list2 = [self.random_str(20) for _ in range(key_num)]
        self.assertEqual(client1.mset(key_list, val_list2, write_mode, 0, existence_opt), [])
        get_vals2 = client2.get(key_list, True)
        self.assertListEqual(get_vals2, val_list2)

        self.assertEqual(client1.delete(key_list), [])

    def test_mset_nx_mode(self):
        """
        Feature: Test mset values by nx existence_opt.
        """
        Context.set_trace_id("test_m_set_value")
        client1 = KVClient(self.host, self.port)
        client2 = KVClient(self.host, self.port)
        client1.init()
        client2.init()

        key_num = 4
        key_list = [self.random_str(15) for _ in range(key_num)]
        old_vals = [self.random_str(20) for _ in range(2)]
        client1.set(key_list[0], old_vals[0])
        client1.set(key_list[1], old_vals[1])

        new_vals = [self.random_str(20) for _ in range(key_num)]
        write_mode = WriteMode.NONE_L2_CACHE
        existence_opt = ExistenceOpt.NX
        self.assertEqual(client2.mset(key_list, new_vals, write_mode, 0, existence_opt), [])

        get_vals = client1.get(key_list, True)
        self.assertListEqual([old_vals[0], old_vals[1], new_vals[2], new_vals[3]], get_vals)
        self.assertEqual(client1.delete(key_list), [])

    def test_generate_key(self):
        """
        Features: Generate a unique key for SET.
        """
        Context.set_trace_id("test_generate_key")
        client = KVClient(self.host, self.port)
        client.init()
        generate_key_len = 36
        key = client.generate_key()
        self.assertEqual(len(key), generate_key_len)
        self.assertEqual(key.find(';'), -1)

    def test_set_evictable_value(self):
        """
        Features: Set evictable value.
        """
        Context.set_trace_id("test_set_evictable_value")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        param = WriteMode.NONE_L2_CACHE_EVICT
        client.set(key, val, param)

    def test_exist(self):
        """
        Features: Check the existence of the given keys in the data system.
        """
        Context.set_trace_id("test_exist")
        client = KVClient(self.host, self.port)
        client.init()

        key1 = self.random_str()
        key2 = self.random_str()
        key3 = self.random_str()
        val = self.random_str(20)
        keys = [key1, key2, key3]

        self.assertEqual(client.exist(keys), [False, False, False])

        client.set(key1, val)
        self.assertEqual(client.exist(keys), [True, False, False])

        client.set(key3, val)
        self.assertEqual(client.exist(keys), [True, False, True])

        client.delete([key1])
        self.assertEqual(client.exist([key1]), [False])

        client.delete([key3])
        self.assertEqual(client.exist(keys), [False, False, False])

        with self.assertRaisesRegex(RuntimeError, r"Invalid parameter"):
            client.exist([])

        max_keys = 100000
        keys_exceed = [self.random_str() for _ in range(max_keys + 1)]
        with self.assertRaisesRegex(RuntimeError, r"The objectKeys size exceed 100000"):
            client.exist(keys_exceed)

    def test_expire(self):
        """
        Feature: Set expiration time for keys.
        """
        Context.set_trace_id("test_expire")
        key1 = self.random_str()
        val1 = self.random_str(20)
        client1 = KVClient(self.host, self.port)
        client1.init()
        param1 = WriteMode.NONE_L2_CACHE
        ttl_second = 100
        client1.set(key1, val1, param1, ttl_second)

        key2 = self.random_str()
        val2 = self.random_str(20)
        client2 = KVClient(self.host, self.port)
        client2.init()
        param2 = WriteMode.NONE_L2_CACHE
        client1.set(key2, val2, param2, ttl_second)
        self.assertEqual(client1.exist([key1, key2]), [True, True])
        new_ttl = 1
        failed_key = client1.expire([key2], new_ttl)
        self.assertEqual(failed_key, [])
        time.sleep(2)
        self.assertEqual(client1.exist([key1, key2]), [True, False])

    def test_health_check(self):
        """
        Feature: check health status of the datasystem worker.
        """
        Context.set_trace_id("test_health_check")
        
        client = KVClient(self.host, self.port)
        self.assertFalse(client.health_check().is_ok())
        client.init()
        self.assertTrue(client.health_check().is_ok())

    def test_set_write_back_l2_cache_evict(self):
        """
        Feature: Test set with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_set_evict")
        key = self.random_str()
        val = self.random_str(20)
        client = KVClient(self.host, self.port)
        client.init()
        param = WriteMode.WRITE_BACK_L2_CACHE_EVICT
        client.set(key, val, param)
        self.assertEqual(client.get([key], True), [val])
        client.delete([key])

    def test_mset_write_back_l2_cache_evict(self):
        """
        Feature: Test mset with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_mset_evict")
        key_num = 3
        key_list = [self.random_str(15) for _ in range(key_num)]
        val_list = [self.random_str(20) for _ in range(key_num)]
        client = KVClient(self.host, self.port)
        client.init()
        write_mode = WriteMode.WRITE_BACK_L2_CACHE_EVICT
        existence_opt = ExistenceOpt.NONE
        self.assertEqual(client.mset(key_list, val_list, write_mode, 0, existence_opt), [])
        get_vals = client.get(key_list, True)
        self.assertListEqual(val_list, get_vals)
        client.delete(key_list)

    def test_mcreate_mset_write_back_l2_cache_evict(self):
        """
        Feature: Test mcreate and mset_buffer with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_mcreate_evict")
        client = KVClient(self.host, self.port)
        client.init()

        keys = ["key1", "key2"]
        sizes = [100, 200]
        ttl_second = 60

        buffers = client.mcreate(keys, sizes, WriteMode.WRITE_BACK_L2_CACHE_EVICT, ttl_second)
        self.assertEqual(len(buffers), len(keys))

        self.assertEqual(buffers[0].GetSize(), 100)
        self.assertEqual(buffers[1].GetSize(), 200)

        client.mset_buffer(buffers)

        retrieved_buffers = client.get_buffers(keys)
        self.assertEqual(len(retrieved_buffers), len(keys))

        self.assertEqual(retrieved_buffers[0].GetSize(), 100)
        self.assertEqual(retrieved_buffers[1].GetSize(), 200)

        client.delete(keys)

    def test_set_value_with_write_back_l2_cache_evict(self):
        """
        Features: Set value without key with WRITE_BACK_L2_CACHE_EVICT mode.
        """
        Context.set_trace_id("test_set_value_evict")
        client = KVClient(self.host, self.port)
        client.init()
        
        val = "test_value_evict"
        # Test with WRITE_BACK_L2_CACHE_EVICT mode
        key = client.set_value(val, WriteMode.WRITE_BACK_L2_CACHE_EVICT)
        self.assertEqual(client.get([key], True), [val])
        
        # Clean up
        client.delete([key])
