# 最佳实践

```{eval-rst}
.. toctree::
  :hidden:

  model_deployment/index.md
  best_practices_for_reliabilty.md
  best_pracitces_for_ub.md
  best_practices_for_rdma.md
```

## [大模型推理加速](model_deployment/index.md)

vLLM Ascend 通过 openYuanrong KVCache 复用长前缀，减少重复计算。首次部署可先了解[部署架构](model_deployment/index.md#部署架构)和[环境要求](model_deployment/environment.md)。

```{include} model_deployment/vllm-ascend.md
:start-after: <!-- model-selector-start -->
:end-before: <!-- model-selector-end -->
:relative-docs: ./
```

[并行参数与端口](model_deployment/vllm-ascend.md) · [补丁列表](model_deployment/environment.md#版本与补丁) · [性能验证](model_deployment/performance.md) · [常见问题](model_deployment/faq.md)

## 可靠性与网络

- [可靠性最佳实践](best_practices_for_reliabilty.md)
- [UB 最佳实践](best_pracitces_for_ub.md)
- [RDMA 最佳实践](best_practices_for_rdma.md)
