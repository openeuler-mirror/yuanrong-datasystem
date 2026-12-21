yr.datasystem.hetero_client.HeteroClient.pre_register_device_memory
===================================================================

.. py:method:: yr.datasystem.hetero_client.HeteroClient.pre_register_device_memory(dev_ptrs, sizes)

    为 ``ROCE`` 或 ``HccsBufferPool`` 的 HiXL 传输预注册显存。写入源和读取目标均须预注册；通过绑定 Worker 共享内存通道的本地拷贝不需要预注册。

    传输类型由绑定 Worker 下发。未启用设备传输或使用 ``HccsFabricMem`` 时，校验参数和连接后返回 ``None``。实际注册前需完成 ACL 初始化并设置当前 device，且与后续传输的 :class:`yr.datasystem.hetero_client.DeviceBlobList` 中的 device id 一致。

    预注册的内存句柄由 HeteroClient 管理，并在 client shutdown 或析构时释放。推荐预注册一块或少量大连续 HBM 目标池，再将后续 MGetH2D 的目标 Blob 分配到这些范围内，避免把大量离散小块逐个预注册。

    参数：
        - **dev_ptrs** (list) - device 内存范围的起始地址列表。
        - **sizes** (list) - device 内存范围大小列表，单位为字节，长度需与 ``dev_ptrs`` 一致。

    返回：
        None

    异常：
        - **TypeError** - 输入参数类型非法。
        - **RuntimeError** - 输入为空、长度不匹配、连接或配置异常，或显存注册失败。

    示例：

        >>> import acl
        >>> from yr.datasystem.hetero_client import HeteroClient
        >>> acl.init()
        >>> device_id = 0
        >>> acl.rt.set_device(device_id)
        >>> client = HeteroClient("127.0.0.1", 31501)
        >>> client.init()
        >>> dev_ptr, _ = acl.rt.malloc(1024 * 1024, 0)
        >>> client.pre_register_device_memory([dev_ptr], [1024 * 1024])
