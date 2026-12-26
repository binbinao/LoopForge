package repo

import (
	"strings"

	"agentflow/internal/domain"
)

// Built-in developer sandbox templates. They are defined in code like the
// generic-docker fallback: never seeded or persisted, read-only, and shared to
// every project. Editing one means copying it into a project-owned sandbox.
const (
	GenericGoSandboxID     = "generic-go"
	GenericRustSandboxID   = "generic-rust"
	GenericPythonSandboxID = "generic-python"
)

const sandboxTemplateGoSetup = `ENV PATH="/usr/local/go/bin:/go/bin:${PATH}" \
    GOPATH=/go \
    GOCACHE=/go/cache \
    GOMODCACHE=/go/pkg/mod \
    GOPROXY="https://goproxy.cn,direct" \
    GOSUMDB=sum.golang.google.cn \
    GO111MODULE=on \
    GOTOOLCHAIN=auto \
    CGO_ENABLED=1

RUN mkdir -p /go/pkg/mod /go/cache /go/bin`

const sandboxTemplateRustSetup = `ENV PATH="/usr/local/cargo/bin:${PATH}" \
    CARGO_HOME=/usr/local/cargo \
    RUSTUP_HOME=/usr/local/rustup \
    RUSTUP_DIST_SERVER=https://rsproxy.cn \
    RUSTUP_UPDATE_ROOT=https://rsproxy.cn/rustup

RUN rustup component add rustfmt clippy \
    && mkdir -p /usr/local/cargo \
    && printf '%s\n' \
      '[source.crates-io]' \
      'replace-with = "rsproxy-sparse"' \
      '[source.rsproxy-sparse]' \
      'registry = "sparse+https://rsproxy.cn/index/"' \
      '[registries.rsproxy]' \
      'index = "https://rsproxy.cn/crates.io-index"' \
      > /usr/local/cargo/config.toml \
    && rustc --version \
    && cargo --version`

const sandboxTemplatePythonSetup = `ENV PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN python --version || python3 --version
RUN pip install --no-cache-dir uv pytest ruff mypy
RUN npm install -g pyright`

// sandboxTemplateDockerfile assembles the shared Agent CLI / Node layer on top
// of a language image. The Node layer only contributes the binaries and npm
// packages the Agent CLIs need; each language keeps its own base toolchain.
func sandboxTemplateDockerfile(base, aptExtra, setup string) string {
	return `FROM node:22-bookworm-slim AS node

FROM ` + base + `

ARG CLAUDE_CODE_PACKAGE=@anthropic-ai/claude-code
ARG CODEX_PACKAGE=@openai/codex
ARG CODEBUDDY_PACKAGE=@tencent-ai/codebuddy-code

COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules
COPY --from=node /usr/local/include/node /usr/local/include/node
RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm \
    && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx

ENV NPM_CONFIG_REGISTRY=https://registry.npmmirror.com

RUN apt-get update \
    && apt-get install -y --no-install-recommends bash build-essential ca-certificates curl gh git jq openssh-client pkg-config python3 ripgrep` + aptExtra + ` \
    && rm -rf /var/lib/apt/lists/* \
    && npm install -g "${CLAUDE_CODE_PACKAGE}" "${CODEX_PACKAGE}" \
    && if [ -n "${CODEBUDDY_PACKAGE}" ]; then npm install -g "${CODEBUDDY_PACKAGE}"; fi

` + setup + `

RUN mkdir -p /workspace
WORKDIR /workspace

CMD ["sh", "-lc", "trap : TERM INT; sleep infinity & wait"]
`
}

var builtInSandboxTemplates = []domain.SandboxProfile{
	{
		ID:          GenericGoSandboxID,
		Name:        "Go 开发沙箱",
		Description: "基于 golang:1.26-bookworm 的 Go 开发环境，内置 Go 1.26、Agent CLI、Git 与常用命令行工具。",
		Toolchain:   "Go 1.26、Node.js 22、npm、Git、GitHub CLI、GCC、Python 3",
		ProjectID:   "platform",
		Shared:      true,
		Driver:      domain.SandboxDriverDocker,
		Dockerfile: &domain.SandboxDockerfile{Content: sandboxTemplateDockerfile(
			"golang:1.26-bookworm", "", sandboxTemplateGoSetup,
		)},
	},
	{
		ID:          GenericRustSandboxID,
		Name:        "Rust 开发沙箱",
		Description: "基于 rust:1-bookworm 的 Rust 开发环境，内置 Rust stable、Cargo、Agent CLI、Git 与常用命令行工具。",
		Toolchain:   "Rust stable、Cargo、Node.js 22、npm、Git、GitHub CLI、GCC、Python 3",
		ProjectID:   "platform",
		Shared:      true,
		Driver:      domain.SandboxDriverDocker,
		Dockerfile: &domain.SandboxDockerfile{Content: sandboxTemplateDockerfile(
			"rust:1-bookworm", "", sandboxTemplateRustSetup,
		)},
	},
	{
		ID:          GenericPythonSandboxID,
		Name:        "Python 开发沙箱",
		Description: "基于 python:3.13-slim-bookworm 的 Python 开发环境，内置 Python 3.13、pip、uv、pytest、ruff、mypy、pyright、Agent CLI、Git 与常用命令行工具。",
		Toolchain:   "Python 3.13、pip、uv、pytest、ruff、mypy、pyright、Node.js 22、npm、Git、GitHub CLI、GCC",
		ProjectID:   "platform",
		Shared:      true,
		Driver:      domain.SandboxDriverDocker,
		Dockerfile: &domain.SandboxDockerfile{Content: sandboxTemplateDockerfile(
			"python:3.13-slim-bookworm", " libffi-dev libssl-dev", sandboxTemplatePythonSetup,
		)},
	},
}

// BuiltInSandboxTemplates returns fresh copies so callers cannot mutate the
// in-code catalog that every project reads.
func BuiltInSandboxTemplates() []domain.SandboxProfile {
	out := make([]domain.SandboxProfile, len(builtInSandboxTemplates))
	for i, template := range builtInSandboxTemplates {
		out[i] = cloneSandboxTemplate(template)
	}
	return out
}

func cloneSandboxTemplate(template domain.SandboxProfile) domain.SandboxProfile {
	if template.Dockerfile != nil {
		dockerfile := *template.Dockerfile
		template.Dockerfile = &dockerfile
	}
	return template
}

func builtInSandboxTemplateIndex(id string) int {
	id = strings.TrimSpace(id)
	if id == "" {
		return -1
	}
	for i, template := range builtInSandboxTemplates {
		if strings.EqualFold(template.ID, id) {
			return i
		}
	}
	return -1
}

func builtInSandboxTemplate(id string) (domain.SandboxProfile, bool) {
	index := builtInSandboxTemplateIndex(id)
	if index < 0 {
		return domain.SandboxProfile{}, false
	}
	return cloneSandboxTemplate(builtInSandboxTemplates[index]), true
}

// IsBuiltInSandboxTemplateID reports whether id names a read-only developer
// template (case-insensitive, matching the catalog's ID comparison).
func IsBuiltInSandboxTemplateID(id string) bool {
	return builtInSandboxTemplateIndex(id) >= 0
}
