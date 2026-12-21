yr.datasystem.hetero_client.HeteroClient.mget_h2d
=================================================

.. py:method:: yr.datasystem.hetero_client.HeteroClient.mget_h2d(keys, data_blob_list, sub_timeout_ms)

    从 host 中获取数据并写入 device 中。

    mget_h2d 和 mset_d2h 需配套使用。

    HCCS 模式下，``data_placement_policy`` 为 ``PREFERRED_META_OWNER`` 时，SDK 按 key 的元数据归属并发请求各 Worker；
    其他策略将整批发给绑定 Worker。数据仍写入该 key 对应的目标位置。
    同一个 key 可重复出现在不同位置。部分成功时，返回的失败 key 保留输入顺序。

    若 mset_d2h 时将多个内存地址拼接写入了 host 的内存，则在 mget_h2d 中自动将 host 内存中的数据拆分成多个内存地址写入 Device。

    若 host 的 key 不再使用，可调用 delete 接口删除。

    参数：
        - **keys** (list) - host 的 key 列表。约束：传入的object key的数量 `<=10000`。
        - **data_blob_list** (list) - :class:`yr.datasystem.hetero_client.DeviceBlobList` 列表。
        - **sub_timeout_ms** (int) - 超时时间，以毫秒为单位，当在指定时间内无法获取完成，则抛出异常。

    返回：
        - **failed_keys** (list) - 用于描述 get 失败的 key。

    异常：
        - **TypeError** - 输入参数存在非法值。
        - **RuntimeError** - 给定列表的对象 key 都未获取成功。