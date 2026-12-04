# 贡献指南 / Contributing

## 中文

### 开始之前

1. 阅读仓库根目录的 AGENTS.md。
2. 阅读 docs/architecture 中与改动相关的 ADR。
3. 确认 OTP、Ra 和 rebar3 版本与 CI 一致。
4. 修改前检查分支、工作区和已有改动，不覆盖他人工作。

### 代码要求

- 遵循 Erlang/OTP behaviour、监督树和错误处理惯例。
- 导出函数提供 -spec。
- Ra 状态机保持确定性，不执行外部 I/O。
- 所有持久化和复制保证必须有实际测试支持。
- 每个 Bug 修复必须增加回归测试。
- 不引入 Redis 或强制 RabbitMQ Server 依赖。
- 未经 ADR 评审，不改变公共 API、事件 Schema 或磁盘格式。

### 文档要求

所有新增或修改的长期维护文档必须中英双语，中文在前、英文在后。接口、测试、运维和故障恢复文档必须说明适用范围、失败语义和未覆盖边界。

### 提交与 PR

- 一个提交聚焦一个逻辑变更。
- PR 描述列出变更、测试命令、真实结果、风险和未完成项。
- 不得把未执行的测试描述为通过。
- 不得将 MVP 测试结果描述成生产级可靠性证明。

## English

### Before you start

1. Read the repository-root AGENTS.md.
2. Read the relevant ADRs under docs/architecture.
3. Use the OTP, Ra, and rebar3 versions pinned by CI.
4. Inspect the branch, working tree, and existing changes before editing; never overwrite another contributor's work.

### Code requirements

- Follow Erlang/OTP behaviour, supervision-tree, and error-handling conventions.
- Add -spec declarations to exported functions.
- Keep Ra state-machine commands deterministic and free of external I/O.
- Back every persistence and replication guarantee with executable tests.
- Add a regression test for every bug fix.
- Do not introduce Redis or a mandatory RabbitMQ Server dependency.
- Do not change public APIs, event schemas, or on-disk formats without ADR review.

### Documentation requirements

Every new or maintained document must be bilingual, Chinese first and English second. API, test, operations, and recovery documentation must state scope, failure semantics, and uncovered boundaries.

### Commits and pull requests

- Keep each commit focused on one logical change.
- PR descriptions must list changes, exact test commands, actual results, risks, and remaining work.
- Never report an unrun test as passing.
- Never present MVP test results as proof of production-grade reliability.
