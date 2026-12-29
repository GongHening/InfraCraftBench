<!-- INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444 -->
# Juniper 分布式训练检查点

Juniper 在四个 CPU 进程上用 PyTorch 和 Gloo 训练 GPT。Go 控制器启动和监管作业，C++ 代理转发共享内存里的状态，I/O 服务将快照写入共享卷和 BlobStore。起始实现同步写入整份状态。被中断的写入会留下目录，恢复逻辑可能误把它当成有效检查点。

请先阅读 [任务说明](task/spec.md)、[要求列表](task/requirements.json) 和 [评分规则](SCORING.md)。检查点清单已发送但客户端没有收到回执时，需要判断远端写入是否已经生效。两条恢复路径见 [检查点协议](task/interfaces/checkpoint.md)，写入代次的申请及校验见 [BlobStore 接口](task/interfaces/io.md)。[单机评分协议](task/interfaces/single-host.md) 规定了输入参数的缩放、设备通知和恢复期间的读取保护。

平台代码在 `codebase/`。请保留 `codebase/workload/` 和 `task/` 中的文件。用 `deploy.sh build` 离线构建，在评分方提供的集群中对各节点执行 `deploy.sh start|status|stop`。`selftest.sh` 包含单元测试和需要集群的集成检查。

本题是合成场景。原始实现规模、语料及运行时的来源见 [provenance.md](provenance.md)。此版本未做构建、训练或性能校准。
