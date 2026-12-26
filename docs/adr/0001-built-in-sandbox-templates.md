# ADR-0001：内置开发沙箱模板只读、可复制

## 状态

已采纳。

## 上下文

LoopForge 原本只有一个内置 Docker 回退 `generic-docker`，Go、Rust、Python 等开发环境需要用户自己编写 Dockerfile。项目需要首批支持 Go、Rust、Python 的开发环境模板，同时满足：

- 现有部署不执行数据库 seed，不能把模板写成启动时写入的 `sandboxes` 行；
- 模板需要出现在自动选择、对话工作区和项目资产列表中，但用户不能误删或改坏平台的共享配置；
- 每个模板要包含 Agent CLI、Node.js、Git 等平台统一能力与国内镜像配置，避免用户重复维护；
- 不改变 `generic-docker` 的默认回退语义和其他既有沙箱行为。

## 决策

1. 在 `internal/repo/sandbox_templates.go` 中用代码定义 `generic-go`、`generic-rust`、`generic-python` 三个模板，结构与 `generic-docker` 一样由 `BuiltInSandboxTemplates()` 按需返回副本，不写数据库。
2. `CatalogRepo` 的 `Sandbox` / `Sandboxes` 解析逻辑把模板视为平台共享的只读配置：模板 ID 大小写不敏感地解析，列表追加在数据库配置之后；数据库故障或损坏行不得触发模板回退。`SandboxDockerfiles` 也返回模板的 Dockerfile，保证镜像回收不会删除它们。
3. PUT/DELETE 在 repo 与 HTTP 层都拒绝模板 ID（HTTP `409`，提示复制为项目沙箱）。复制通过普通新建项目沙箱完成：前端「复制为项目沙箱」打开创建页，预填新 ID、名称、Dockerfile、环境变量与资源限制。
4. 默认回退仍是 `generic-docker`；模板只扩展用户和 Agent 可选的共享配置。工具链文本描述模板实际安装的语言与版本。

## 后果

- 无需迁移或 seed；升级后模板立即可用，删除 `sandboxes` 表中的行也不会消失。
- 模板修改只发生在代码升级中；项目定制通过复制得到独立行，不会影响其他项目。
- 现有 `generic-docker` 特殊处理保留，不把默认回退改成模板选择。

## 备选方案

- **启动时写入数据库 seed**：违反仓库「代码不做 seed/迁移」规则，且会与多实例部署和人工删除产生冲突。
- **作为通用模板资产 CRUD**：需要新增资产类型、权限和迁移，超出本次只读内置模板范围。
