# 基于Cmake自定义编译


## 编译环境准备

|软件名称|版本|作用|
|-|-|-|
|openEuler|22.03/24.03|运行/编译openYuanrong datasystem的操作系统|
|[Python](#安装-python)|3.9-3.13|openYuanrong datasystem的运行/编译依赖Python环境|
|[CANN](#安装-cann非必须)|8.5|（非必须）运行/编译异构相关特性的依赖库|
|[rdma-core](#安装-rdma-core非必须)|35.1|（非必须）运行/编译RDMA特性的依赖库|
|[wheel](#安装wheel和setuptools)|0.35.1+|openYuanrong datasystem使用的Python打包工具|
|auditwheel、patchelf、packaging|见 `scripts/requirements-wheel.txt`|默认 Python 主包的 manylinux 修复与校验|
|[setuptools](#安装wheel和setuptools)|44.0+|openYuanrong datasystem使用的Python包管理工具|
|[GCC](#安装编译依赖库)|7.5.0+|用于编译openYuanrong datasystem的C编译器|
|[G++](#安装编译依赖库)|7.5.0+|用于编译openYuanrong datasystem的C++编译器|
|[libtool](#安装编译依赖库)|-|编译构建openYuanrong datasystem的工具|
|[git](#安装编译依赖库)|-|openYuanrong datasystem使用的源代码管理工具|
|[Make](#安装编译依赖库)|-|openYuanrong datasystem使用的编译构建工具|
|[CMake](#安装编译依赖库)|3.18.3+|编译构建openYuanrong datasystem的工具|
|[patch](#安装编译依赖库)|2.5+|openYuanrong datasystem使用的源代码补丁工具|

### 方式1：使用openYuanrong提供的编译镜像

如果需要快速安装，可以使用构建好的编译镜像，镜像地址：swr.cn-southwest-2.myhuaweicloud.com/openyuanrong/datasystem-compile:<version>

 | 镜像版本 | 支持架构 |	 
 | ------ | ------ |	 
 | v0.6.3-openeuler-22.03 | X86_64、ARM64 |	 

```bash
docker pull swr.cn-southwest-2.myhuaweicloud.com/openyuanrong/datasystem-compile:v0.6.3-openeuler-22.03
```

**编译镜像说明**

- 编译镜像包含编译所需的所有依赖，包括C++ SDK、命令行工具、Python SDK等，可以快速体验openYuanrong datasystem。
- 编译镜像不包含[Ascend](#安装-cann非必须)和[Rdma](#安装-rdma-core非必须)相关依赖，需要自行安装。

### 方式2：自定义准备环境
#### 安装 Python

<details>
<summary>Python安装步骤（点我展开）</summary>

[Python](https://www.python.org/)可通过Conda进行安装。

安装Miniconda：

```bash
cd /tmp
curl -O https://mirrors.tuna.tsinghua.edu.cn/anaconda/miniconda/Miniconda3-py311_23.10.0-1-Linux-$(arch).sh
bash Miniconda3-py311_23.10.0-1-Linux-$(arch).sh -b
cd -
. ~/miniconda3/etc/profile.d/conda.sh
conda init bash
```

执行完上述命令后，重启shell，conda会在shell初始化完成后准备就绪。

安装完成后，可以为Conda设置清华源加速下载，参考[此处](https://mirrors.tuna.tsinghua.edu.cn/help/anaconda/)。

创建虚拟环境，以Python 3.11.4为例：

```bash
conda create -n py311 python=3.11.4 -y
conda activate py311
```

可以通过以下命令查看Python版本。

```bash
python --version
```

</details>


#### 安装wheel和setuptools

在安装完成Python后，使用以下命令安装。

```bash
pip install wheel
pip install -U setuptools
```

#### 安装编译依赖库

使用以下命令安装。

```bash
sudo yum install gcc gcc-c++ git patch make libtool cmake -y
```

### 安装 CANN（非必须）

> 如无需运行/编译异构对象特性，可跳过 CANN 安装步骤

<details>
<summary>CANN安装步骤（点我展开）</summary>

CANN的安装依赖Python环境，请确保您在开始安装CANN之前环境中的Python已经就绪。

在[Ascend官网](https://www.hiascend.com/developer/download/community/result?module=cann&cann=8.2.RC1)下载CANN run包，安装 run 包：
```bash
chmod +x ./Ascend-cann-toolkit_<version>_linux-<arch>.run
./Ascend-cann-toolkit_<version>_linux-<arch>.run --install --quiet
```

安装完成后，若显示如下信息，则说明软件安装成功：
```bash
Toolkit:  Ascend-cann-toolkit_<version>_linux-<arch> install success
```

如果用户未指定安装路径，则软件会安装到默认路径下，默认安装路径如下：
| 用户身份   | 默认路径                |
| ------ | ------------------- |
| root   | `/usr/local/Ascend` |
| 非 root | `$HOME/Ascend`     |

加载环境变量（非 root 示例）：
```bash
source ${HOME}/Ascend/ascend-toolkit/set_env.sh
```
</details>

### 安装 rdma-core（非必须）

> 如无需运行/编译RDMA特性，可跳过 rdma-core 安装步骤

<details>
<summary>rdma-core安装步骤（点我展开）</summary>

[rdma-core](https://github.com/linux-rdma/rdma-core)可通过yum进行安装。

安装rdma-core:
```bash
sudo yum install rdma-core-devel
```

安装完成后，可通过以下命令查看软件是否安装成功：
```bash
ls -l /usr/lib64/libibverbs.so
ls -l /usr/lib64/librdmacm.so
```
若输出类似以下内容则说明安装成功：
```bash
lrwxrwxrwx. 1 root root 15 Mar 23  2022 /usr/lib64/libibverbs.so -> libibverbs.so.1
lrwxrwxrwx. 1 root root 14 Mar 23  2022 /usr/lib64/librdmacm.so -> librdmacm.so.1
```

</details>


## 源码编译安装

### 下载源码

```bash
git clone https://gitcode.com/openeuler/yuanrong-datasystem.git
```

### 编译

默认构建会生成主 wheel。请先在仓库根目录安装打包依赖，确保 `auditwheel` 和 `patchelf` 可从 PATH 调用。
使用 `-P` 指定其他 Python 时，该解释器也需要安装 `packaging`。无需 Python 包时可用 `-P off` 跳过。

```bash
python3 -m pip install -r scripts/requirements-wheel.txt
bash build.sh -j 8
```

CMake 和 Bazel 在 `DS_JEMALLOC_LG_PAGE` 未设置或为空时，由 jemalloc 自动探测构建机页大小。
正式发版时，发布任务须显式设置 `DS_JEMALLOC_LG_PAGE=16`，例如 `DS_JEMALLOC_LG_PAGE=16 bash build.sh -j 8`。
仅选择 `Release` 构建类型不会指定页大小。试装后用 `dscli --build-info` 核对静态库和动态库均为 64 KiB。

在 x86_64 和 aarch64 Linux 上，CMake 和 Bazel 的 `build.sh` 流程使用构建机的 glibc 和架构确定 manylinux 目标。
脚本调用 auditwheel 修复主包，检查平台标签、插件哈希和 Python 扩展的运行时库搜索路径。
通过检查的主包直接写入 `output/`，不会上传到 PyPI。Ascend 版本沿用 `openyuanrong-datasystem` 包名，
运行时需要兼容的 CANN 和驱动。GPU 版本依赖环境中的 CUDA 和 NCCL。Python 客户端随主包交付，不再单独生成 SDK wheel。

在与 wheel 对应的 Python 环境中，可用以下命令验证可信构建产物。
验证脚本使用 Twine 检查元数据，离线安装主包，再检查动态库依赖并尝试导入 KVClient。
如果包中包含 TransferEngine 扩展，脚本也会尝试导入该扩展。

```bash
python3 -m pip install twine
python3 scripts/verify_wheel.py output/openyuanrong_datasystem-*.whl
```

`-X` 缺省为 `cpu`，始终包含 CPU 基础功能。多个选项用逗号分隔，顺序和重复项不影响结果。
`cpu:rdma` 增加 UCX；`cpu:ub` 增加 URMA，仅支持 aarch64。x86_64 和 aarch64 均可加 `npu`，
要求 CANN 和 HIXL 8.5.2+，支持 RoCE、HCCS。缺少依赖时构建失败。尚不支持 `npu:ub`。
`gpu` 开启 CUDA，`gpu,npu` 同时编入两个设备后端。编入多个后端不代表可以同时启用。

```bash
bash build.sh -X cpu
bash build.sh -X cpu:rdma,npu
# aarch64
bash build.sh -X cpu:ub,cpu:rdma,npu
```

不同配置的发布构建应分别使用独立的 `-B` 和 `-o` 目录。`-U on` 仅用于模拟测试，不能和 `cpu:ub` 同用。
`build.sh` 已移除旧的 UB 下载选项 `-D`。`cpu:ub` 默认使用系统 URMA 头文件，也可同时导出 `URMA_PKG_URL` 和 `URMA_PKG_SHA256`，
参见 [UB 下载包编译](../../best_practices/best_pracitces_for_ub.md#通过下载包编译可选)。
wheel 不附带 UMDK 或 CANN 运行库。使用 UB 时由宿主机提供 UMDK，使用 NPU 时由宿主机提供 CANN。
未指定下载包时，测试模式在找不到 URMA 运行库时可能切换为模拟实现，清单不将其列作 UB。模拟包仅供测试。
部署 tar 包和 wheel 的文件路径基线检查见仓库 `scripts/package_manifest/README.md`。

StreamCache 默认不编译；需要使用 Stream SDK 时显式开启：

```bash
bash build.sh -X cpu --stream-cache on
bash build.sh -X cpu --stream-cache off
```

该开关同时控制 C++、Python、Java、Go 的 Stream 接口。直接使用 CMake 时传入
`-DBUILD_STREAM_CACHE=ON/OFF`；复用曾开启的构建目录时，关闭必须显式传入 `OFF`。

Python 源码调试或测试使用构建生成的完整包（自定义构建目录时替换 `build`）：

```bash
PYTHONPATH="$PWD/build/generated${PYTHONPATH:+:$PYTHONPATH}" python3 -c 'import yr.datasystem'
```

如需编译异构对象带昇腾的特性，需要在开始编译前需要初始化Ascend相关的环境变量，非 root 用户执行：
```bash
source ${HOME}/Ascend/ascend-toolkit/set_env.sh
```
root 用户执行：
```bash
source /usr/local/Ascend/ascend-toolkit/set_env.sh
```

执行编译脚本:

```bash
cd yuanrong-datasystem
bash build.sh -X npu
```

其中：

- `build.sh`中默认的编译线程数为8，如果编译机性能较差可能会出现编译错误，可在执行中增加-j{线程数}来减少线程数量。如`bash build.sh -j4`。
- 关于`build.sh`更多用法请执行`bash build.sh -h`获取帮助或者参看脚本头部的说明。


编译成功后，会在output产生如下编译产物：

```text
output/
|-- openyuanrong_datasystem-0.5.0-cp311-cp311-manylinux_2_34_x86_64.whl
|-- yr-datasystem-v0.5.0.tar.gz
```

### 安装

```bash
pip install output/openyuanrong_datasystem-*.whl
```

## 从源码嵌入 Host KVClient

父工程将 DataSystem 固定为 Git 子模块，编译 bridge 时链接 `Datasystem::client_static`。

```cmake
cmake_minimum_required(VERSION 3.20)
project(Host LANGUAGES CXX)

add_subdirectory(third_party/yuanrong-datasystem/cmake/static-sdk ds-sdk)
add_library(xllm_yuanrong_store_bridge SHARED bridge.cpp)
target_link_libraries(xllm_yuanrong_store_bridge PRIVATE Datasystem::client_static)
```

`bridge.cpp` 直接包含 `<datasystem/kv_client.h>`。需要原生 Linux、C++17 和 libstdc++。父工程可以先定义自己的 protobuf、gflags 和 brpc target。首次 configure 在独立的 DS 构建目录准备第三方库，使用仓库选定的版本、生成工具和补丁。通过 `DS_OPENSOURCE_DIR` 可指定可复用的缓存。配置时用 `DS_STATIC_SDK_JOBS` 或环境变量 `CMAKE_BUILD_PARALLEL_LEVEL` 统一指定并行度，默认 8。

静态 Client 源码与头文件直接来自子模块。DS 从 CMake File API 读取共享库消费者实际使用的归档和链接顺序。构建 bridge 时增量编译 Client。公开 target 随附固定依赖版本的弱 TLS 绑定声明，使这些可选初始化函数在 bridge 内解析。升级相关依赖时应在最终共享库上复核动态符号。独立构建使用编译器默认 libstdc++ ABI，父工程也可在引入子目录前将 `DS_GLIBCXX_USE_CXX11_ABI` 设为 0 或 1。公开 target 为调用 DS 的 bridge 选择匹配的 ABI。

xLLM 负责 bridge 的 C 接口、最终导出白名单、`dlopen` 和 wheel 打包。Host KVClient 及配套依赖静态链接进 bridge，运行时使用平台的系统 C/C++ 运行库。前缀 jemalloc 负责 DS 自有分配，C ABI 两侧各自释放自己分配的对象。
