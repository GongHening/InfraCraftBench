# 贡献指南

欢迎通过 [Issues](https://github.com/GongHening/InfraCraftBench/issues) 报告问题，或提交 Pull Request。本文说明修改题目和共用内容时要保持一致的东西。仓库的组织方式见 [README](README.md)，评分方式见 [grader/README.md](grader/README.md)，构建与镜像登记见[维护指南](tools/README.md)。

## 改动之后要保持一致的东西

各题的评分流程见题目目录下的 `README.md`。

- **评分配置和镜像清单。** 改动 `tests/profile.json` 后，把它的 SHA-256 写入同目录 `release.json` 的 `profile_sha256`。检查项、判定条件、种子或阈值发生变化时，同步更新 `tests/profile.json` 的 `profile`、`task.toml` 的 `[verifier].profile` 和根 README 题目表里的评分配置名称。
- **镜像身份。** 在 `tests/release.json` 的 `images` 中填写 `manifest`。只有预期镜像 ID 与它不同才需加 `image_id`。`archives` 中的镜像始终保留自己的 `image_id`。
- **摘要清单。** 许多题的评分程序在评分前核对评分源码或参考答案的摘要（`evaluator-lock.json`、`*.sha256`、写在评分程序里的摘要常量）。改动被它们覆盖的文件后要重新计算；不要为了让核对通过而放宽核对本身。
- **参考答案。** 评分时的参考答案由三步得到：复制起始代码 `environment/app`，运行 `solution/solve.sh` 把 `solution/app` 的文件放上去，再删去 `solution/deleted.txt`（若有）列出的文件。按模板生成的阶梯题没有起始代码，参考答案就是 `solution/app`；F2-D2、F2-D3、F2-D4 的参考答案还要加上 Go 模块目录 `vendor/`，它不在仓库里，评分时取自资产镜像 `f2-vendor-30596c1c`（变量 `CB_F2_VENDOR`）。F2-D4 的 `tests/evaluate.py` 计算参考答案摘要时包含 `vendor/`。改起始代码时要确认参考答案仍然成立，并重算覆盖参考答案的摘要。
- **任务说明只有一份。** `tasks/<题号>/instruction.md` 是唯一的一份，不放进 `environment/app`；评分程序不能要求提交里有这个文件。
- **评测侧的副本。** 有的题在 `tests/` 里保存了起始代码中接口文件的副本，两者必须逐字节相同。
- **共用内容。** 从根目录运行 `bash tools/check-offline`。离线检查和镜像构建都从[共用源码](tools/inputs/shared/)准备依赖。修改依赖时先检查[补丁](tools/image/patches/)和各题的锁定清单，然后[更新共用源码摘要](tools/README.md#共用源码)。
- **评分镜像。** 评分程序、参考答案或依赖变动后，从受影响题目的 `task.toml` 移除不再对应当前源码的 `[grader]`、`[verifier].reference_run` 和 `[verifier].reference_duration_sec`。保留评分配置、主机要求和运行依赖清单。重新构建、验证后再按[评分指南](tools/README.md#构建和登记评分镜像)登记。
- **埋设的缺陷。** 改动场景题或综合题起始代码里的缺陷时，同步该题 README 的“埋设的缺陷”一节。

## 写法

- **不依赖某一台机器。** 不要把主机名、站点名、用户名、主目录、检出的绝对路径或某台机器的 CPU 编号写进文件。程序从自身的位置推导路径；CPU 的分配从当前可用的 CPU 计算，或取自环境变量。文档写需要的条件，不写具体的机器。
- **评分时不写题目目录。** 监督程序在评分前后各记录一次 `tasks/<题号>/` 的内容，有变化就把全部测试记为 FAIL。评分程序的输出都写到输出目录或它自己建的临时目录里。
- **不提交运行记录。** 智能体的会话记录、带账号标识的日志和评分输出不入库。
- **公开标记。** 每道题的 `instruction.md` 以及起始代码和参考答案里的大多数文件带[公开标记](tools/inputs/shared/canary.yaml)；新增这类文件时，只要格式允许写注释就带上它。
- **语言。** 仓库文档（各级 README、本文件）用中文；任务说明、接口文件等任务材料和代码注释用英文。

## 提交与签署

提交使用 [DCO 1.1](https://developercertificate.org/) 签署：`git commit -s`。Pull Request 里请写明改了什么、做了哪些检查以及结果；没有重新评分的改动要明说。
