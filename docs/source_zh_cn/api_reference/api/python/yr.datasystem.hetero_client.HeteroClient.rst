yr.datasystem.hetero_client.HeteroClient
========================================

.. py:class:: yr.datasystem.hetero_client.HeteroClient(host="", port=0, connect_timeout_ms=9000, token="", client_public_key="", client_private_key="", server_public_key="", access_key="", secret_key="", tenant_id="", req_timeout_ms=0, *, enable_local_cache=True, data_placement_policy=DataPlacementPolicy.PREFERRED_SAME_NODE, service_discovery=None)

    异构对象客户端。注册时从绑定的 Worker 获取 Ascend 传输类型和对应的 HIXL 配置，初始化不要求已绑定 NPU。

    参数：
        - **host** (str) - 数据系统 Worker 的主机 IP 地址。传入 ``service_discovery`` 时可省略，默认为 ``""`` 。
        - **port** (int) - 数据系统 Worker 的端口号。传入 ``service_discovery`` 时可省略，默认为 ``0`` 。
        - **connect_timeout_ms** (int) - 客户端连接和请求超时时间，单位为毫秒。默认值： ``9000`` 。
        - **token** (str) - 客户端认证令牌。默认值： ``""`` 。
        - **client_public_key** (str) - 用于 curve 认证的客户端公钥。默认值： ``""`` 。
        - **client_private_key** (str) - 用于 curve 认证的客户端私钥。默认值： ``""`` 。
        - **server_public_key** (str) - 用于 curve 认证的服务端公钥。默认值： ``""`` 。
        - **access_key** (str) - AK/SK 授权使用的访问密钥。默认值： ``""`` 。
        - **secret_key** (str) - AK/SK 授权的密钥。默认值： ``""`` 。
        - **tenant_id** (str) - 租户 ID。默认值： ``""`` 。
        - **req_timeout_ms** (int) - 请求超时时间，单位为毫秒。当 req_timeout_ms<=0 时，req_timeout_ms 与 connect_timeout_ms 相同。默认值： ``0`` 。
        - **enable_local_cache** (bool) - 只能按名称传入。控制普通对象操作是否优先使用绑定 Worker，默认为 ``True`` 。不决定 HCCS 读请求的路由。异步 HCCS 写走绑定 Worker。
        - **data_placement_policy** (DataPlacementPolicy) - 只能按名称传入，不改变传输后端。同步和异步 HCCS 读在 ``PREFERRED_META_OWNER`` 下按 key 的元数据归属分组；两个同节点策略均将整批读请求发给绑定 Worker。
          同步 HCCS 写按 key 选择目标 Worker，不受 ``enable_local_cache`` 影响。默认 ``PREFERRED_SAME_NODE`` 优先写同节点，无可用同机 Worker 时回退到哈希环。``REQUIRED_SAME_NODE`` 只允许同机写入，无可用同机 Worker 时返回错误。``PREFERRED_META_OWNER`` 优先写各 key 的元数据所属节点。若拓扑未提供同机候选，已建立的绑定 SHM 通道也可用于确认本机身份。FabricMem 同机传输仍使用 HiXL。
        - **service_discovery** (:doc:`yr.datasystem.service_discovery.CoordinatorServiceDiscovery`) - 只能按名称传入。用于选择绑定 Worker，传入前须调用其 ``init()`` 方法。默认为 ``None`` ，此时须提供 ``host`` 和 ``port`` 。

    输出：
        HeteroClient

    **通过 Coordinator 发现 Worker 并配置元数据亲和写入**

    .. code-block:: python

        from yr.datasystem.hetero_client import HeteroClient
        from yr.datasystem.kv_client import DataPlacementPolicy
        from yr.datasystem.service_discovery import CoordinatorServiceDiscovery, CoordinatorServiceDiscoveryOptions

        options = CoordinatorServiceDiscoveryOptions()
        options.service_address = "127.0.0.1:17471"
        discovery = CoordinatorServiceDiscovery(options)
        discovery.init()
        client = HeteroClient(service_discovery=discovery,
                              data_placement_policy=DataPlacementPolicy.PREFERRED_META_OWNER)
        client.init()

    **方法**：

    .. list-table::
       :widths: 40 60
       :header-rows: 0

       * - :doc:`init <yr.datasystem.hetero_client.HeteroClient.init>`
         - 初始化异构对象客户端。
       * - :doc:`mget_h2d <yr.datasystem.hetero_client.HeteroClient.mget_h2d>`
         - 从 host 中获取数据并写入 device 中。
       * - :doc:`mget_h2d_from_multi_buffers <yr.datasystem.hetero_client.HeteroClient.mget_h2d_from_multi_buffers>`
         - 通过二维地址和大小列表将 host 对象直接写入多个 device buffer。
       * - :doc:`pre_register_device_memory <yr.datasystem.hetero_client.HeteroClient.pre_register_device_memory>`
         - 为 HccsBufferPool 预注册显存，其他有效传输模式跳过注册。
       * - :doc:`mset_d2h <yr.datasystem.hetero_client.HeteroClient.mset_d2h>`
         - 将 device 的数据写入到 host 中。
       * - :doc:`mset_d2h_from_multi_buffers <yr.datasystem.hetero_client.HeteroClient.mset_d2h_from_multi_buffers>`
         - 通过二维地址和大小列表将多个 device buffer 写入 host 对象。
       * - :doc:`async_mget_h2d <yr.datasystem.hetero_client.HeteroClient.async_mget_h2d>`
         - 从 host 中获取数据并写入 device 中的异步接口。
       * - :doc:`async_mset_d2h <yr.datasystem.hetero_client.HeteroClient.async_mset_d2h>`
         - 将 device 的数据写入到 host 中的异步接口。
       * - :doc:`delete <yr.datasystem.hetero_client.HeteroClient.delete>`
         - 删除 host 中的 key，与 mget_h2d / mset_d2h 配套使用。
       * - :doc:`dev_publish <yr.datasystem.hetero_client.HeteroClient.dev_publish>`
         - 将 device 上的内存发布为数据系统的异构对象。发布后的异构对象可通过 dev_subscribe 获取。
       * - :doc:`dev_subscribe <yr.datasystem.hetero_client.HeteroClient.dev_subscribe>`
         - 订阅发布到数据系统的异构对象，并接收数据写入 data_blob_list。数据通过 device to device 通道直接传输。
       * - :doc:`dev_mset <yr.datasystem.hetero_client.HeteroClient.dev_mset>`
         - 通过数据系统缓存 Device 上的数据。
       * - :doc:`dev_mget <yr.datasystem.hetero_client.HeteroClient.dev_mget>`
         - 获取 device 中的数据。
       * - :doc:`dev_local_delete <yr.datasystem.hetero_client.HeteroClient.dev_local_delete>`
         - 从数据系统删除本节点上此 key 的元数据，不再管理此 key 对应的 device 内存。
       * - :doc:`dev_delete <yr.datasystem.hetero_client.HeteroClient.dev_delete>`
         - 从数据系统删除此 key 的元数据，不再管理此 key 对应的 device 内存。
       * - :doc:`async_dev_delete <yr.datasystem.hetero_client.HeteroClient.async_dev_delete>`
         - 从数据系统删除此 key 的元数据的异步接口，删除成功后不再管理此 key 对应的 device 内存。
       * - :doc:`generate_key <yr.datasystem.hetero_client.HeteroClient.generate_key>`
         - 生成唯一的键。
       * - :doc:`get_meta_info <yr.datasystem.hetero_client.HeteroClient.get_meta_info>`
         - 获取keys 对应的元数据信息。
       * - :doc:`batch_is_exist <yr.datasystem.hetero_client.HeteroClient.batch_is_exist>`
         - Batch-check key existence and return integer indicators.
       * - :doc:`exist <yr.datasystem.hetero_client.HeteroClient.exist>`
         - 检查给定的键在数据系统中是否存在。

.. toctree::
    :maxdepth: 1
    :hidden:

    yr.datasystem.hetero_client.HeteroClient.init
    yr.datasystem.hetero_client.HeteroClient.mget_h2d
    yr.datasystem.hetero_client.HeteroClient.mget_h2d_from_multi_buffers
    yr.datasystem.hetero_client.HeteroClient.pre_register_device_memory
    yr.datasystem.hetero_client.HeteroClient.mset_d2h
    yr.datasystem.hetero_client.HeteroClient.mset_d2h_from_multi_buffers
    yr.datasystem.hetero_client.HeteroClient.async_mget_h2d
    yr.datasystem.hetero_client.HeteroClient.async_mset_d2h
    yr.datasystem.hetero_client.HeteroClient.delete
    yr.datasystem.hetero_client.HeteroClient.dev_publish
    yr.datasystem.hetero_client.HeteroClient.dev_subscribe
    yr.datasystem.hetero_client.HeteroClient.dev_mset
    yr.datasystem.hetero_client.HeteroClient.dev_mget
    yr.datasystem.hetero_client.HeteroClient.dev_local_delete
    yr.datasystem.hetero_client.HeteroClient.dev_delete
    yr.datasystem.hetero_client.HeteroClient.async_dev_delete
    yr.datasystem.hetero_client.HeteroClient.generate_key
    yr.datasystem.hetero_client.HeteroClient.get_meta_info
    yr.datasystem.hetero_client.HeteroClient.batch_is_exist
    yr.datasystem.hetero_client.HeteroClient.exist
