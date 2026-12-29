# 评分维护工具

[日常评分和成绩汇总](../grader/README.md)使用 `grader/`。本目录用于修改题目、验证评分逻辑和重建镜像。

## 共用源码

离线检查和镜像构建共用[准备脚本](image/stage-inputs)。它从当前目录树读取[共用依赖](inputs/shared/)、[启动器](inputs/shared/grader/launch)、[监督程序](inputs/shared/grader/supervisor/)和[隔离代码](inputs/shared/grader/cb_sandbox.py)。浅克隆和导出的源码都能使用这些文件。

脚本用 GNU tar 统一目录顺序、时间、属主和权限，校验[源码摘要](inputs/shared.sha256)，在临时目录应用[公共补丁](image/patches/)，再从 [grader/](../grader/) 安装评分表、二元评分、配对比较和失败证据校验模块。镜像内的路径仍为 `shared/`。SimAccel v0 的测试向量、公开标记的 UUID、S9 的语料域分隔符和 S13 的权重生成种子保持不变。

有意更新共用依赖后，先检查 `tools/inputs/shared/` 中的文件和可执行权限。确认没有本地生成文件或凭据，再从仓库根目录刷新摘要并运行检查。

```bash
tar --format=gnu --sort=name --mtime=@0 --numeric-owner --owner=0 --group=0 \
    --mode='u+rwX,go+rX,go-w' --exclude=__pycache__ --exclude='*.py[co]' \
    -C tools/inputs -cf - shared | sha256sum | cut -d' ' -f1 >tools/inputs/shared.sha256
bash tools/check-offline
```

## 构建和登记评分镜像

验证本地更改时先手动构建。评分入口默认选择构建出的本地任务标签，其他兼容镜像可用 `--image` 指定。

```bash
tools/image/build base       # 基础镜像，标签 infracraftbench-grader-base:dev
tools/image/build S14        # 一道题的评分镜像，标签 infracraftbench-grader:s14
```

- 验证未提交的改动时用 `tools/image/build --worktree S14`（需要 Python 3 和 Git）。它只复制 `grader/`、`tools/image/` 和指定题目下受版本控制的工作区文件、该题 `tests/profile.json` 的 `inputs` 列出的其他题目测试文件和根目录 `LICENSE`，以及该题 `tests/` 中未被忽略、路径不含隐藏项的新源码（`.py`、`.sh`、`.h`、`.c`、`.cpp`）。构建还会校验并展开共用源码，纳入本题的 `tests/performance.json`、`grader/` 中的 `verified_failure.py`、`binary_scoring.py` 和 `paired_scoring.py`，以及 [build](image/build) 明确列出的[公共代码补丁](image/patches/)。其他新增文件需先用 `git add` 登记。构建前请检查这些源码中没有凭据。镜像用 `worktree-` 加准备后的源码摘要标识检出，仅供本地验证。正式登记前请从干净的提交重新构建、验证。
- 构建 F1-D2、F1-D3、F1-D4 还需要 Go 1.27.3 或 SHA-256 匹配的 `ICB_IDLOAD_BINARY`，详见 [F1 负载发生器](../grader/README.md#f1-负载发生器)。
- 入口会核对镜像的 `org.infracraftbench.grader.profile` 标签和题目的 `[verifier].profile`，缺失或不一致时拒绝运行。相同配置名下修改源码后仍需重新构建。
- 题目镜像以 `tools/image/base.ref` 记录的已发布基础镜像为底，`CB_GRADER_BASE` 可以换成别的基础镜像，例如尚未发布的本地标签。
- 评分镜像仅包含运行所需的题目文件、共用依赖、许可证和入口脚本。主机端汇总工具、构建脚本、各题的 `task.toml` 和顶层说明文档留在检出目录。在 Git 工作区里构建时导出 `HEAD`，工作区必须没有未提交的改动。没有 Git 的目录按原样使用，但不包含 `tools/image/dockerignore` 列出的本地环境、缓存、构建产物，以及代理运行工具可能留在目录里的运行输出（`runs`）和模型配置（`bench.env`，里面有 API 密钥）；目录根下的 `.cb-checkout` 文件可以写明它导出自哪个提交。
- 评分程序在主机一侧还要调用别的系统工具时，把 Ubuntu 包名逐行写在 `tasks/<题号小写>/tests/grader.apt` 里（`#` 开头的是注释），构建时装进镜像。
- `docker run --rm infracraftbench-grader:s14 --versions` 打印镜像的系统、Python 和库版本、Docker 客户端版本、额外安装的包、题号和检出的提交。

在独占主机上用新镜像完整评一次题内参考答案。

```bash
grader/grade --task S14 --image infracraftbench-grader:s14 --out 新目录
```

取得 PASS（退出码 0）后再推送镜像，并将摘要、Python 版本和提交 ID 写进该题 `task.toml` 的 `[grader]` 表。

```toml
[grader]
image = "docker.io/congraaa/infracraftbench@sha256:<推送后的 digest>"
python = "3.10.12"
commit = "<镜像内检出的提交>"
```

`python` 和 `commit` 取自镜像的 `--versions` 输出。没有参考答案的通过记录时，不写下文的 `reference_run` 和 `reference_duration_sec`。`grade` 默认选择本地构建的任务标签，使用登记的镜像请把摘要传给 `--image`。

构建标识 `commit` 原样记录镜像的 `checkout` 字段，便于核对镜像来源。部分标识来自归档前的构建环境，重建时直接使用当前源码和固定依赖即可。复现实验请按 `image` 中的摘要拉取镜像。用题内参考答案复核源码时，对照 `.bench/receipt.json` 的 `source_inputs_sha256` 和下文的登记值。提交的内容也参与输入摘要计算，因此只在参考答案运行之间比较。

把参考答案的这次评分写进同一个文件的 `[verifier]` 表。`reference_run` 是这次运行的 ID（`result.json` 的 `run_id`），`reference_duration_sec` 是它的时长（`.bench/receipt.json` 的 `finished` 减 `started`，四舍五入到秒）。`reference_inputs_sha256` 记录同一份回执中的 `source_inputs_sha256`。同步更新根 README 题目表里的评分镜像标签。如果源码与登记的版本已不一致，移除失效的镜像和验证字段，保留当前 `profile` 及主机要求。运行依赖继续由 `tests/release.json` 固定。

## 单元测试

在 Linux 检出根目录运行 `bash tools/check-offline`。PR 的 [离线检查](../.github/workflows/offline.yml) 使用同一入口。完整检查需要 Python 3.11 或更高版本、PyYAML、支持 Draft 2020-12 的 jsonschema 4、Git、Bash、GNU patch 和 C 编译器。它不构建镜像，也不运行真实提交。若已备有经核验的模拟器库，运行前可将 `SIMACCEL_LIB`、`SIMTOK_LIB` 分别设为 `libsimaccel.so`、`libsimtok.so` 的绝对路径，以执行 F2-D2 的参考实现搜索测试。

脚本将当前题目、评分工具和测试复制到临时目录，按构建时的方式补齐固定版本的依赖。随后运行共用测试、分别应用并编译 F2-D2 和 F2-D3 的本地补丁、核对评分源码摘要和 F2-D4 清单、按实测入口装配并编译 S11 采集器和精简计划，再分别运行各题 `tests/` 中的 Python 单元测试。S14 用模拟容器启动器核对实际服务命令、环境变量和配置字段。二元评分测试使用仓库内的真实配分表、题目配置和性能规则，模拟适配器输出。

| 文件 | 覆盖什么 |
| --- | --- |
| `test_materials.py` | 题目表、预算、评分配置摘要、跨题依赖路径、不可改文件、评分侧副本和 F2 并发参数 |
| `test_isolation.py` | 隔离报告的逐题镜像清单、解题材料中的隐藏标记、符号链接、跨阶段复制范围和外部依赖校验 |
| `test_image_build.py` | 工作区构建的文件范围与源码摘要 |
| `test_grade.py` | 评分镜像的选择、版本校验和 X3 完整模式 |
| `test_performance.py` | 95% 判定、可选指标、零值边界和配对流程 |
| `test_scoring.py` | 逐个必过项的扣分、25 题模拟结果、收据、汇总和文档算例 |
| `test_verified_failure.py` | 独立判负证据、角色和覆盖、收据冲突、证据缺口的二元计分 |
| `test_summarize.py` | 主机与镜像配分表一致性、独立汇总、整套与系列统计、暂定均值和重复输入 |
