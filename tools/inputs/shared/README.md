# 共用内容

几道题共用的内容放在这里。只被一道题使用的文件都在该题自己的目录 `tasks/<题号>/` 里。

| 路径 | 内容 | 谁在用 |
| --- | --- | --- |
| [`grader/`](grader/README.md) | 评分入口：`grade` 在主机上启动一道题的评分镜像；`launch` 拉取该题的镜像、解包资产并启动监督程序；`supervisor/` 启动该题的评分程序，观察它启动的容器，写出结果和收据；`image/` 是评分镜像的构建方法 | 全部 25 题 |
| `cbtools/` | 评分程序共用的 Python 库：存储类和推理类阶梯题的原生评分器（`grader/`）、容器与网络命名空间的管理（`runtime/`）、KVP 协议编解码（`protocols/`）、提交的静态检查（`validation/`）、F3 的开发驱动与运行时锁（`runtime/f3/`） | F1-D2、F1-D3、F1-D4、F2-D2、F2-D3、F2-D4、F3-D2、F3-D3、S11、S13 的评分；F1、F2 资产包的构建；F3 运行时镜像的构建（`f3/runtime.Dockerfile` 复制 `runtime/f3/corpus.py` 和 `runtime/f3/assets.py`） |
| `simaccel/` | 模拟加速器 SimAccel：设备核心、守护进程、客户端库、分词器、判定用的参照实现和接口文件，见其中的 README | F2-D2、F2-D3、F2-D4、S11、S12、S13、S14、X2、X5 的评分。S2 使用资产镜像中的预编译程序和这里的管理协议文件 |
| `f1-suites/` | `assemble` 在评分包中合并共用模块和题目专用模块。`common/` 存放这三题共用的 19 个模块，`d3-d4/` 存放后两题共用的 6 个模块 | F1-D2、F1-D3、F1-D4 |
| `f1-tools/` | 存储类题目的 Go 工具：节点代理 `idnode`、负载 `idload`、检查 `idcheck`、故障卷 `idfs` | F1-D4、F1-D5、F2-D4、S9、S11 的评分；F1-D2、F1-D3、F2-D2、F2-D3 资产包和 F3-D2 评测镜像的构建 |
| [`images/`](images/README.md) | 多道题共用的构建镜像和节点镜像的配方 | 评分时用的是已发布的镜像，配方只在重建时用到 |
| `f3/` | F3 运行时镜像的配方（解释器、三个轮子、语料） | F3-D2 的运行时镜像；F3-D3、S3、S19、X5 的资产镜像或运行镜像里是同一套运行时和语料 |
| `corpus/` | 训练语料 corpus-v1 的构建脚本、来源清单和来源记录 | 同上，只在重建时用到 |
| `pins.env` | 上面两项配方用到的下载地址、版本和校验和 | `f3/runtime.Dockerfile`、`tasks/f3-d2/tests/image/` |
| `Makefile` | 两个构建目标：`build-tools` 编译 `f1-tools` 的四个工具到 `shared/build/bin`，`build-simaccel` 编译模拟加速器。用法是 `make -C shared 目标` | F2-D4 评分时没有预编译工具的情况；资产包的构建 |
| `canary.yaml`、`canary.hidden.yaml` | 公开标记和隐藏标记，含义写在两个文件的注释里 | 隐藏标记被 F1、F2 阶梯题的评分程序用来拒绝含有评分材料的提交 |

## 改动这里的文件之前

- **`shared/` 是 Python 的导入根。** 评分程序把 `shared/` 放在 `PYTHONPATH` 上来导入 `cbtools`，监督程序的导入根则是 `shared/grader/`。`shared/grader/` 和 `shared/simaccel/` 里不能加 `__init__.py`：S11 的评分程序有一个自己的模块叫 `grader`，F2-D3 的评测程序（`tasks/f2-d3/tests/scenarios.py`）要导入评分工具包里的客户端模块 `simaccel`，而 `shared/` 在这两题的搜索路径上都排在最前面（F2-D3 用的是它暂存的副本），这两个目录一旦成为包就会遮住那两个模块。S13 也有一个叫 `grader` 的模块，但它的评分目录排在 `shared/` 之前。
- **F1 检查模块。** 评分包中每个模块名只对应一个实现。三题共用的模块放入 `f1-suites/common/`，D3 和 D4 共用的放入 `f1-suites/d3-d4/`，各题专用的留在 `tests/package/tests/suites/`。
- **SimAccel 管理协议。** S2、S11、S12 和 S13 在暂存评分源码时从 `simaccel/interfaces/` 复制 `simaccel_admin.proto` 到 `oracle/`。修改协议时需同步 S2 的 `tests/grading/evaluator-lock.json` 及 `tests/execute` 里的锁摘要。
- **F2 评分补丁。** F2-D2 评分时给 `grader/run.py` 和 `grader/f2/` 下的六个模块打补丁（`tasks/f2-d2/tests/verifier-rules.patch`），再核对打完补丁后的摘要（同目录的 `verifier-rules.sha256`）；F2-D3 用 `tasks/f2-d3/tests/native.patch`，它还涉及 `runtime/simaccel.py` 和 `simaccel/daemon/internal/dev/step.go`。改动这些文件后，检查两份补丁能否应用，并更新受影响的摘要。
- **F2-D4 的评分库清单。** 评分程序按 `tests/package/hidden/verifier-manifest.json` 核对暂存的评分库。更新共用库或 F2-D4 的替换模块后，运行 `tasks/f2-d4/tests/refresh-verifier-manifest` 更新清单，再加 `--check` 核对。修改 `tests/native/` 下的模块也要更新 `tests/evaluator-lock.sha256`。
- **其他题的补丁。** `tasks/f1-d4/tests/image/idfs.patch` 和 `tasks/f1-d5/tests/prepare-tools` 按原文修改 `f1-tools/cmd/idfs/main.go` 和 `cmd/idnode/main.go`；S14 在 `tasks/s14/tests/image/simaccel/` 里保存了 `simaccel` 中三个文件的改动版本。改动这些文件后要核对补丁还能打上。
- **评分输入。** 多道题的 `tests/profile.json` 把这里的目录列在 `inputs` 里，监督程序会把它们每个文件的摘要记进输出目录的 `.bench/source-inputs.json`，收据里是这份清单的摘要 `source_inputs_sha256`。这些摘要只是记录，不与固定值比较。
- **评分镜像不会跟着变。** 评分镜像里装的是构建镜像时的整份检出。改动这里的文件之后，用到它的题已登记的评分镜像就不再对应当前目录树，要按 [`grader/README.md`](grader/README.md) 重新构建并重新评参考答案。
