# Glossary

本仓库领域词汇。命名、测试和说明统一使用这里的词，避免同义漂移。

- **沙箱配置（Sandbox Profile）**：一次执行使用的隔离环境配置。`docker` 沙箱内嵌 Dockerfile 与构建上下文文件；`native` 沙箱只有环境变量，使用执行机器已安装的工具。对应 `domain.SandboxProfile` 与 `/api/sandboxes`。
- **内置默认沙箱 `generic-docker`**：平台的 Docker 回退配置，定义在代码中（不依赖数据库 seed）。没有可用自定义或模板选择时 LOOP 与对话工作区回退到它；数据库中保存的 `generic-docker` 配置优先于内存回退，且不可删除。
- **内置沙箱模板（Built-in Sandbox Template）**：与 `generic-docker` 一样定义在代码中的只读沙箱配置，`id` 为 `generic-go`、`generic-rust`、`generic-python`。它们向所有项目共享、不写入 `sandboxes` 表，不能通过 PUT/DELETE 修改或删除；使用时复制为项目沙箱。
- **项目沙箱（Project Sandbox）**：`ProjectID` 指向具体项目的沙箱配置，由项目成员维护。复制内置模板得到的就是项目沙箱，可改标识、名称、Dockerfile 和限制。
- **共享沙箱（Shared Sandbox）**：`Shared=true` 的平台或项目沙箱，可被其他项目及自动选择看到。但共享状态不是编辑授权：模板与未迁移的保留默认仍只读，项目共享沙箱只有所属项目可写。
- **工具链说明（Toolchain）**：沙箱配置里的 `toolchain` 文本，描述镜像已安装的语言与工具及版本，供 Agent 自动选择沙箱。它不触发任何安装，实际可用性以 Dockerfile 为准。
- **沙箱镜像回收（Sandbox Dockerfile retention）**：清理旧镜像时保留目录中所有可用沙箱（含内置模板）的 Dockerfile，避免模板镜像因没有被引用而被回收。
