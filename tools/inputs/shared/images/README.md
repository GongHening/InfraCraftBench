# 共用镜像的构建

评分时，启动器按各题 `tests/release.json` 里的摘要拉取镜像。维护者在仓库根目录执行以下命令可以重建工具链和节点镜像。

```bash
docker build -t infracraftbench-build:dev -f shared/images/build.Dockerfile shared/images
docker build --build-arg BUILD_IMAGE=infracraftbench-build:dev --target node -t infracraftbench-node:dev -f shared/images/f2-runtime.Dockerfile shared/images
```

| 配方 | 本地标签 | 用途 |
| --- | --- | --- |
| `build.Dockerfile` | `infracraftbench-build:dev` | 编译提交和 F1、F2 评分工具包，提供 Go、Rust、Node.js、JDK、Maven、Gradle 和 uv。 |
| `f2-runtime.Dockerfile` 的 `node` 阶段 | `infracraftbench-node:dev` | 运行节点、部署和评测容器。从构建镜像复制 Node.js 和 Java 运行时。 |
| `f2-runtime.Dockerfile` 的 `sdk` 阶段 | `infracraftbench-sdk:local` | 在节点镜像上设置 `HOME=/tmp` 和默认命令。S2 的 `tests/image/node-sdk/Dockerfile` 默认以它为 SDK 基础镜像。 |

`PYTHONPATH=shared python3 -m cbtools runtime --build --images` 会在组装 F2 运行时后构建 `node` 和 `sdk` 两个阶段。若本机缺少内部网络 `idd-br`，该命令也会创建它。

部分依赖未固定版本，重建结果可能与已发布镜像不同。采用新镜像时，更新相关题目的 `tests/release.json`，重新构建评分镜像并验证参考答案。
