@AGENTS.md

## Claude Code 快速指引

- 修改接口、SSE 事件或错误码前，先阅读 `contracts/api-spec.md` 与 `docs/server-design.md`。
- 本仓库为纯 Go 服务（Go 1.25 + Gin），本地通过 `go.mod` `replace` 引用同级 `../MAgent`（严禁改动 `../MAgent`）。
- 修改代码后务必运行 `go build ./... && go vet ./... && go test -race -count=1 ./...` 确认无竞态和回归；新增并发或 SSE 行为必须补充确定性 Fake Provider 测试（参考 `internal/httpapi/server_test.go`）。
