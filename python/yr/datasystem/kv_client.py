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
State cache client python interface.
"""
from __future__ import absolute_import
from enum import Enum
from typing import List
import warnings

from yr.datasystem.lib import libds_client_py as ds
from yr.datasystem.object_client import WriteMode, ClientTransportProtocol, validate_transport_protocols
from yr.datasystem.util import Validator as validator
from yr.datasystem.service_discovery import CoordinatorServiceDiscovery

DEFAULT_FAST_TRANSPORT_MEM_SIZE = 256 * 1024 * 1024
MAX_FAST_TRANSPORT_MEM_SIZE = 2 * 1024 * 1024 * 1024


class ExistenceOpt(Enum):
    """
    Features: Wrapping the ExistenceOpt.
    """

    NONE = ds.ExistenceOpt.NONE
    NX = ds.ExistenceOpt.NX


class DataPlacementPolicy(Enum):
    """
    Features: Wrapping the DataPlacementPolicy for Set/MSet placement when local cache is disabled.

    ===================================  ==================================================================
    Definition                            Description
    ===================================  ==================================================================
    `DataPlacementPolicy.PREFERRED_SAME_NODE`  Prefer placing Set/MSet payloads on the same node as the bound worker.
    `DataPlacementPolicy.REQUIRED_SAME_NODE`   Require placing Set/MSet payloads on the same node as the bound worker.
    `DataPlacementPolicy.PREFERRED_META_OWNER` Route Set/MSet payloads to the metadata owner directly.
    ===================================  ==================================================================
    """

    PREFERRED_SAME_NODE = ds.DataPlacementPolicy.PREFERRED_SAME_NODE
    REQUIRED_SAME_NODE = ds.DataPlacementPolicy.REQUIRED_SAME_NODE
    PREFERRED_META_OWNER = ds.DataPlacementPolicy.PREFERRED_META_OWNER


class SetParam:
    """
    The set property of key
    """

    def __init__(self) -> None:
        self.write_mode = WriteMode.NONE_L2_CACHE
        self.ttl_second = 0
        self.existence = ExistenceOpt.NONE

    # Defines the reliability of object
    write_mode: WriteMode
    # Time-To-Live,unit is second
    ttl_second: int
    # Determines if setting is allowed when the key already exists.
    existence: ExistenceOpt


class AppendParam:
    """
    The append property of key
    """

    def __init__(self) -> None:
        self.write_mode = WriteMode.NONE_L2_CACHE
        self.ttl_second = 0
        self.is_update_ttl = False
        self.initial_capacity_bytes = 0
        self.max_total_size_bytes = 0

    # Defines the reliability of object. Append only supports NONE_L2_CACHE and NONE_L2_CACHE_EVICT.
    write_mode: WriteMode
    # Time-To-Live,unit is second. Only used when the key is created by Append or is_update_ttl is True.
    ttl_second: int
    # Whether to refresh the existing key's TTL with ttl_second when appending.
    is_update_ttl: bool
    # Initial allocation size in bytes for a new key. Zero selects the default allocation strategy.
    initial_capacity_bytes: int
    # Maximum committed size in bytes, bound at key creation. Zero means no explicit limit.
    max_total_size_bytes: int


class ReadOnlyBuffer:
    """
    Features: Wrapping a state value, i.e., a read only buffer.
    """

    def __init__(self, state_val_buffer: ds.StateValueBuffer):
        self._state_val_buffer = state_val_buffer

    def immutable_data(self, with_latch=False, timeout_sec=60) -> memoryview:
        """ Get an immutable data memory view.
        Args:
            with_latch(bool): Whether acquiring the latch before buffer getting.
            timeout_sec(int): The try-lock timeout_sec, the default value is 60 seconds.

        Returns:
            The immutable memory view of the buffer.

        Raises:
            TypeError: Raise a type error if the input parameter is invalid.
            RuntimeError: Raise a runtime error if acquire read latch fails.
        """
        args = [["with_latch", with_latch, bool], ["timeout_sec", timeout_sec, int]]
        validator.check_args_types(args)
        validator.check_param_range("timeout_sec", timeout_sec, 1, validator.INT32_MAX_SIZE)
        self._check_buffer()
        mem_view_buffer = self._state_val_buffer.ImmutableData(with_latch, timeout_sec)
        if mem_view_buffer is None:
            raise RuntimeError(r"The memory view buffer is none, we fail in rlatch")
        return memoryview(mem_view_buffer)

    def rlatch(self, timeout_sec=60):
        """ Acquire the read-lock to protect the buffer from concurrent writes.

        Args:
            timeout_sec(int): The try-lock timeout_sec, the default value is 60 seconds.

        Raises:
            TypeError: Raise a type error if the input parameter is invalid.
            RuntimeError: Raise a runtime error if acquire read latch fails.
        """
        args = [["timeout_sec", timeout_sec, int]]
        validator.check_args_types(args)
        validator.check_param_range("timeout_sec", timeout_sec, 1, validator.INT32_MAX_SIZE)
        self._check_buffer()
        latch_status = self._state_val_buffer.RLatch(timeout_sec)
        if latch_status.is_error():
            raise RuntimeError(latch_status.to_string())

    def unrlatch(self):
        """ Release the read-lock.

        Raises:
            RuntimeError: Raise a runtime error if release read latch fails.
        """
        self._check_buffer()
        unlatch_status = self._state_val_buffer.UnRLatch()
        if unlatch_status.is_error():
            raise RuntimeError(unlatch_status.to_string())

    def _check_buffer(self):
        """ Check to make sure that self._buffer is not None.

        Raises:
            RuntimeError: Raise a runtime error if self._buffer is None
        """
        if self._state_val_buffer is None:
            raise RuntimeError(r"The buffer is None, please create it first.")
        if not isinstance(self._state_val_buffer, ds.StateValueBuffer):
            raise TypeError(r"The state value buffer is incorrect.")


class KVClient:
    """
    Features: Data system State Cache Client management for python.
    """

    def __init__(
        self,
        host: str = "",
        port: int = 0,
        connect_timeout_ms=9000,
        token: str = '',
        client_public_key: str = "",
        client_private_key: str = "",
        server_public_key: str = "",
        access_key="",
        secret_key="",
        tenant_id="",
        req_timeout_ms=0,
        fast_transport_mem_size=DEFAULT_FAST_TRANSPORT_MEM_SIZE,
        service_discovery=None,
        enable_local_cache=True,
        data_placement_policy=DataPlacementPolicy.PREFERRED_SAME_NODE,
        transport_protocols=None
    ):
        """Constructor of the KVClient class

        Args:
            host(str): The host of the worker. If the host is not filled in, we will initialize it from the environment
                       variable, and the initialization of other parameters (such as port, token, etc) is also similar.
            port(int): The port of the worker.
            connect_timeout_ms(int): The timeout interval for the connection between the client and worker.
            token(str): A string used for authentication.
            client_public_key(str): The client's public key, for curve authentication.
            client_private_key(str): The client's private key, for curve authentication.
            server_public_key(str): The worker server's public key, for curve authentication.
            access_key(str): The access key used by AK/SK authorize.
            secret_key(str): The secret key for AK/SK authorize.
            tenant_id(str): The tenant ID.
            req_timeout_ms(int): The timeout of request, when req_timeout_ms<=0, req_timeout_ms is the same
            with connect_timeout_ms.
            fast_transport_mem_size(int): The memory pool size in bytes used by client fast transport. Default is
            256MB. The valid range is [1, 2GB].
            service_discovery(CoordinatorServiceDiscovery): The service discovery instance for
            discovering available workers. If provided, the native client will use service discovery to find worker
            addresses instead of using the provided host and port. Call service_discovery.init() before creating
            KVClient.
            enable_local_cache(bool): Indicates whether to enable the local client cache. Default is True. When False,
            Get/MGet query metadata owners through the transport layer instead of using the bound worker path.
            data_placement_policy(DataPlacementPolicy): Set/MSet data placement policy. Only takes effect when
            enable_local_cache is False. Default is DataPlacementPolicy.PREFERRED_SAME_NODE, matching the C++
            ConnectOptions default. Independent of enable_local_cache: callers may set
            DataPlacementPolicy.PREFERRED_META_OWNER to route Set/MSet to the metadata owner.
            transport_protocols(list): The allowed network data protocols for host traffic in priority order.
            Each element must be a ClientTransportProtocol value, the list has at most 2 entries, and duplicate
            protocols are rejected. None or an empty list selects AUTO: [TCP] in an SDK built without URMA,
            [URMA, TCP] in a URMA-enabled SDK. Same-host SHM keeps priority over both. Example:
            [ClientTransportProtocol.TCP, ClientTransportProtocol.URMA] prefers TCP and allows URMA as fallback.
            Default is None (AUTO).

        Raises:
            RuntimeError: Raise a runtime error if the client fails to connect to the worker.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["connect_timeout_ms", connect_timeout_ms, int],
            ["client_public_key", client_public_key, str],
            ["client_private_key", client_private_key, str],
            ["server_public_key", server_public_key, str],
            ["access_key", access_key, str],
            ["secret_key", secret_key, str],
            ["tenant_id", tenant_id, str],
            ["fast_transport_mem_size", fast_transport_mem_size, int],
            ["enable_local_cache", enable_local_cache, bool],
            ["data_placement_policy", data_placement_policy, type(DataPlacementPolicy.PREFERRED_SAME_NODE)],
        ]

        if service_discovery is not None:
            args.insert(0, ["service_discovery", service_discovery, CoordinatorServiceDiscovery])
            if host or port:
                warnings.warn("host and port are ignored when service_discovery is provided", stacklevel=2)
        else:
            args.insert(0, ["host", host, str])
            args.insert(1, ["port", port, int])

        validator.check_args_types(args)
        validator.check_param_range("connect_timeout_ms", connect_timeout_ms, 0, validator.INT32_MAX_SIZE)
        validator.check_param_range(
            "fast_transport_mem_size", fast_transport_mem_size, 1, MAX_FAST_TRANSPORT_MEM_SIZE
        )
        transport_protocol_values = self._validate_transport_protocols(transport_protocols)

        if service_discovery is None:
            host_provided = bool(host)
            port_provided = port > 0
            if host_provided != port_provided:
                raise RuntimeError("host and port must be provided together, or use service_discovery")
        elif not service_discovery.initialized:
            raise RuntimeError("service_discovery is not initialized, call init() before creating KVClient")

        # Positional order matches the pybind KVClient constructors: the
        # service_discovery (std::shared_ptr<IServiceDiscovery>) slot sits
        # before enable_local_cache/data_placement_policy in the with-discovery
        # overload. Build the list with the matching tail order so positional
        # dispatch picks the correct overload.
        client_args = [
            host,
            port,
            connect_timeout_ms,
            token,
            client_public_key,
            client_private_key,
            server_public_key,
            access_key,
            secret_key,
            tenant_id,
            req_timeout_ms,
            fast_transport_mem_size,
        ]
        if service_discovery is not None:
            client_args.append(service_discovery.native_discovery)
        client_args.append(enable_local_cache)
        client_args.append(data_placement_policy.value)
        client_args.append(transport_protocol_values)
        self._client = ds.KVClient(*client_args)

    @staticmethod
    def _validate_transport_protocols(transport_protocols):
        return validate_transport_protocols(transport_protocols)

    def init(self):
        """ Init a client to connect to a worker.

        Raises:
            RuntimeError: Raise a runtime error if the client fails to connect to the worker.
        """
        status = self._client.Init()
        if status.is_error():
            raise RuntimeError(status.to_string())

    def set(self, key, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """ Invoke worker client to set the value of a key.

        Args:
            key(str): The key of string data.
            val(memoryview, bytes, bytearray, str): The data to be set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
                The options are as follows:
                    WriteMode.NONE_L2_CACHE:
                        Indicates that objects are only written to the cache.
                    WriteMode.WRITE_THROUGH_L2_CACHE:
                        Indicates that objects are synchronously written to both the cache and the L2 storage.
                        This mode ensures high data reliability but may affect performance due to 
                        the synchronous write operation.
                    WriteMode.WRITE_BACK_L2_CACHE:
                        Indicates that objects are initially written to the cache, and an asynchronous task is 
                        triggered to write the data to the L2 storage.
                        This improves performance but may lead to data loss if the worker fails before the data is 
                        persisted to the L2 storage.
                    WriteMode.NONE_L2_CACHE_EVICT:
                        Indicates that objects are only cached and are evictable when the cache capacity is 
                        insufficient. Data reliability is not required, and the data will not be written to 
                        the L2 storage upon eviction.
                    WriteMode.WRITE_BACK_L2_CACHE_EVICT:
                        Indicates that objects are cached and are evictable when the cache capacity is insufficient.
                        The data is asynchronously written to the L2 storage to improve reliability, 
                        but the object may be evicted from the cache before the write completes if the cache is full.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
        Raises:
            RuntimeError: Raise a runtime error if fails to set the value of the key.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["key", key, str],
            ["val", val, memoryview, bytes, bytearray, str],
            [
                "write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_BACK_L2_CACHE),
                type(WriteMode.WRITE_THROUGH_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
                type(WriteMode.WRITE_BACK_L2_CACHE_EVICT),
            ],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)

        if isinstance(val, str):
            val = str.encode(val)
        status = self._client.Set(key, val, write_mode.value, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def append(self, key, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, is_update_ttl=False,
               initial_capacity_bytes=0, max_total_size_bytes=0):
        """ Append a binary suffix to a key.

        The key can be a new key or a key created by Append. Append does not support the local cache mode;
        it requires a routed client (enable_local_cache=False).

        Args:
            key(str): The key of string data.
            val(memoryview, bytes, bytearray, str): The nonempty bytes to append.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
                Append only supports the following options:
                    WriteMode.NONE_L2_CACHE:
                        Indicates that objects are only written to the cache. This is the default.
                    WriteMode.NONE_L2_CACHE_EVICT:
                        Indicates that objects are only cached and are evictable when the cache capacity is
                        insufficient. The data will not be written to the L2 storage upon eviction.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
            is_update_ttl(bool): Whether to refresh an existing key's TTL using ttl_second when appending.
                If False, the existing expiration time is preserved.
            initial_capacity_bytes(uint32): Initial allocation size in bytes for a new key.
                If set to 0, the default allocation strategy is used. This value must not exceed
                max_total_size_bytes when the latter is nonzero.
            max_total_size_bytes(uint64): Maximum committed size in bytes, bound at key creation.
                If the appended suffix would exceed this limit, the call fails. Existing keys keep
                their bound limit. If set to 0, no explicit limit is applied.

        Raises:
            RuntimeError: Raise a runtime error if fails to append the value to the key.
                For example, the key or val is empty, the local cache mode is enabled, or the suffix
                would exceed max_total_size_bytes.
            TypeError: Raise a type error if the input parameter is invalid.
            ValueError: Raise a value error if the write_mode is not supported by Append.
        """
        args = [
            ["key", key, str],
            ["val", val, memoryview, bytes, bytearray, str],
            [
                "write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
                type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
                type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)
            ],
            ["ttl_second", ttl_second, int],
            ["is_update_ttl", is_update_ttl, bool],
            ["initial_capacity_bytes", initial_capacity_bytes, int],
            ["max_total_size_bytes", max_total_size_bytes, int]
        ]
        validator.check_args_types(args)
        if write_mode not in (WriteMode.NONE_L2_CACHE, WriteMode.NONE_L2_CACHE_EVICT):
            raise ValueError("append only supports WriteMode.NONE_L2_CACHE or WriteMode.NONE_L2_CACHE_EVICT")

        if isinstance(val, str):
            val = str.encode(val)
        status = self._client.Append(key, val, write_mode.value, ttl_second, is_update_ttl,
                                     initial_capacity_bytes, max_total_size_bytes)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def set_value(self, val, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """Invoke worker client to set the value of a key.

        Args:
            val(memoryview, bytes, bytearray, str): The data to be set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.

        Returns:
            key: The key of object. If set failed, it will return empty string.

        Raises:
            RuntimeError: Raise a runtime error if fails to set the value of the key.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["val", val, memoryview, bytes, bytearray, str],
            [
                "write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
                type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
                type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)
            ],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)
        if isinstance(val, str):
            val = str.encode(val)
        key = self._client.SetValue(val, write_mode.value, ttl_second)
        return key

    def mcreate(self, keys, sizes, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0):
        """Batch create shared-memory Buffers in datasystem.

           The returned Buffers can be filled directly with data; subsequently call mset_buffer()
           to cache it. This interface avoids the need for temporary memory and reduces
           one extra memory copy. The max keys size < 2000.

        Args:
            keys(str): The keys of objects.
            sizes(uint32): The sizes to create.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.

        Returns:
            buffer_array: Return the buffer for the object to set.

        Raises:
            RuntimeError: Raise a runtime error if all the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["sizes", sizes, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int]
        ]
        validator.check_args_types(args)

        status, buffer_array = self._client.MCreate(keys, sizes, write_mode.value, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return buffer_array

    def mset_buffer(self, buffers):
        """Batch setter for multiple buffers.

           This interface is used together with mcreate to cache a batch of shared-memory Buffers into the
           datasystem. The max keys size < 2000.

        Args:
            buffers(StateValueBuffer):  A list of buffer objects previously returned by `mcreate`,
            each containing data ready to be stored.

        Raises:
            RuntimeError: Raise a runtime error if one of the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["buffers", buffers, list]]
        validator.check_args_types(args)

        status = self._client.MSetBuffer(buffers)

        if status.is_error():
            raise RuntimeError(status.to_string())

    def get_buffers(self, keys: list):
        """ Retrieve multiple objects as read-only buffers.

        Args:
            keys(str): The key list of string type.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)

        status, buffer_array = self._client.MGetBuffer(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())

        return buffer_array

    def mset(self, keys, vals, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, existence_opt=ExistenceOpt.NONE):
        """Multi-key set interface, it can batch set keys and return failed keys. The max keys size < 2000 and
           the max value for key to set < 500 * 1024.

        Args:
            keys(str): The keys of objects.
            vals(memoryview, bytes, bytearray, str): The vals to set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data:
                If the value is greater than 0, the data will be deleted automatically after expired.
                If set to 0, the data need to be manually deleted.
            existence_opt(ExistenceOpt): Controlling the behavior of Set keys.
                The options are as follows:
                ExistenceOpt.NONE: Set the key without checking whether the key exists.
                ExistenceOpt.NX: Only set the key if it does not already exist.

        Returns:
            failedKeys: Return the keys that failed to set.

        Raises:
            RuntimeError: Raise a runtime error if all the keys set fail.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["vals", vals, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int],
            ["existence_opt", existence_opt, type(ExistenceOpt.NONE), type(ExistenceOpt.NX)]
        ]
        validator.check_args_types(args)
        vals = [val.encode() if isinstance(val, str) else val for val in vals]

        status, failed_keys = self._client.MSet(keys, vals, write_mode.value, ttl_second, existence_opt.value)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def msettx(self, keys, vals, write_mode=WriteMode.NONE_L2_CACHE, ttl_second=0, existence_opt=ExistenceOpt.NONE):
        """Deprecated transactional multi-key set interface.

        This deprecated API is kept only for SDK compatibility and always raises RuntimeError.

        Args:
            keys(str): The keys of objects.
            vals(memoryview, bytes, bytearray, str): The vals to set.
            write_mode(WriteMode): controls whether data is written to the L2 cache to enhance data reliability.
            ttl_second(uint32): controls the expire time of the data.
            existence_opt(ExistenceOpt): Controlling the behavior of Set keys.

        Raises:
            RuntimeError: Always raised because this is a deprecated API.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [
            ["keys", keys, list],
            ["vals", vals, list],
            ["write_mode", write_mode, type(WriteMode.NONE_L2_CACHE), type(WriteMode.WRITE_THROUGH_L2_CACHE),
             type(WriteMode.WRITE_BACK_L2_CACHE), type(WriteMode.NONE_L2_CACHE_EVICT),
             type(WriteMode.WRITE_BACK_L2_CACHE_EVICT)],
            ["ttl_second", ttl_second, int],
            ["existence_opt", existence_opt, type(ExistenceOpt.NONE), type(ExistenceOpt.NX)]
        ]
        validator.check_args_types(args)
        vals = [val.encode() if isinstance(val, str) else val for val in vals]

        status = self._client.MSetTx(keys, vals, write_mode.value, ttl_second, existence_opt.value)
        if status.is_error():
            raise RuntimeError(status.to_string())

    def get_read_only_buffers(self, keys: list = None) -> List[ReadOnlyBuffer]:
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        status, buffer_array = self._client.GetReadOnlyBuffers(keys)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())

        buffer_list = []
        for buffer in buffer_array:
            buf = None
            if buffer is not None:
                buf = ReadOnlyBuffer(buffer)
            buffer_list.append(buf)

        return buffer_list

    def get(self, keys: list = None, convert_to_str: bool = False):
        """ Get the values of all given keys.

        Args:
            keys(list): The key list of string type.
            convert_to_str(bool): True: convert the return value to string, False: return bytes directly.
        Returns:
            values(list): The value list of keys. If the key is not found, it will raise RuntimeError.

        Raises:
            RuntimeError: Raise a runtime error if fails to get the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        if keys is None:
            raise RuntimeError(r"The input of keys list should not be empty")
        status, values = self._client.Get(keys)  # returned value is bytes type
        if status.is_error():
            raise RuntimeError(status.to_string())
        if convert_to_str is False:
            return values
        ret_vals = []
        for val in values:
            ret_vals.append(val.decode() if val is not None else None)
        return ret_vals

    def delete(self, keys: list = None):
        """ Delete the values of all given keys.

        Args:
            keys(list): The data list of string type.

        Returns:
            failed_keys(list): The failed delete keys.

        Raises:
            RuntimeError: Raise a runtime error if fails to delete the value of all keys.
            TypeError: Raise a type error if the input parameter is invalid.
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        if keys is None:
            raise RuntimeError(r"The input of keys list should not be empty")
        status, failed_keys = self._client.Del(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def generate_key(self, prefix: str = ''):
        """ Generate a unique key for SET.

        Args:
            prefix(str): The key prefix. If prefix is empty, a random UUID key is returned;
                if prefix is non-empty, prefix is returned as-is.

        Returns:
            key(string): The unique key, if the key fails to be generated, an empty string is returned.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> client.init()
            >>> client.generate_key()
            '0a595240-5506-4c7c-b1f7-7abfb1eb4add'
            >>> client.generate_key('my_key')
            'my_key'
        """
        args = [["prefix", prefix, str]]
        validator.check_args_types(args)
        status, key = self._client.generate_key(prefix)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return key

    def exist(self, keys) -> list:
        """
        Check the existence of the given keys in the data system.

        Args:
            keys(list): The data list of string type. Constraint: The number of keys cannot exceed 10,000.

        Returns:
            exists(list): The existence of the corresponding key.

        Raises:
            RuntimeError: Raise a runtime error if all keys do not exist.
            TypeError: Raise a type error if the input parameter is invalid.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> keys = [self.random_str() for _ in range(3)]
            >>> val = self.random_str(20)
            >>> client.set(keys[0], val)
            >>> client.set(keys[2], val)
            >>> client.exist(keys)
            [True, False, True]
        """
        args = [["keys", keys, list]]
        validator.check_args_types(args)
        status, exists = self._client.exist(keys)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return exists

    def expire(self, keys, ttl_second) -> list:
        """
        Set the expiration time for key list (in seconds).

        Args:
            keys(list): The data list of string type. Constraint: The number of keys cannot exceed 10,000.
            ttl_second(uint32): TTL in seconds. If the value is greater than 0, the data will be deleted automatically
                after expired. If set to 0, the data need to be manually deleted.

        Returns:
            failed_keys(list): The keys that setting expiration time failed.

        Raises:
            RuntimeError: Raise a runtime error if all keys expiring failed.
            TypeError: Raise a type error if the input parameter is invalid.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> keys = [self.random_str() for _ in range(3)]
            >>> val = self.random_str(20)
            >>> ttl_second = 6000
            >>> client.set(keys[0], val)
            >>> client.set(keys[2], val)
            >>> client.expire(keys, ttl_second)
        """
        args = [["keys", keys, list], ["ttl_second", ttl_second, int]]
        validator.check_args_types(args)
        status, failed_keys = self._client.expire(keys, ttl_second)
        if status.is_error():
            raise RuntimeError(status.to_string())
        return failed_keys

    def health_check(self) -> "Status":
        """
        Check the health status of the worker service.

        Returns:
            Status: health status of the datasystem worker.

        Examples:
            >>> from yr.datasystem.kv_client import KVClient
            >>> client = KVClient('127.0.0.1', 18482)
            >>> client.init()
            >>> client.health_check().is_ok()
            True
        """
        return self._client.HealthCheck()
