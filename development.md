# 构建、测试与覆盖率

本页保留开发入口。产品安装与投递见 [README.md](README.md)、[usage/install.md](usage/install.md)。

## 命令

```sh
make build       # go build ./...
make vet         # go vet ./...
make test        # pkg/ 与 cmd/ 的单元测试（-v 逐例输出）
make cover       # 同一批单测 + 语句覆盖率门禁（≥80%）
make acceptance  # tests/ 下的集成用例
make pack        # 打出扩展包（默认不带控制器镜像；发布包用 CONTROLLER_IMAGE=... 或 --controller-image）
make check       # build + vet + cover
```

CI 在 `pull_request` 与 `main` 上依次执行 `make check`、`make acceptance`、`make pack`；`main` 推送与 `v*` 标签还会由发布作业构建并推送控制器镜像，再用该提交镜像的 digest 执行 `make pack` 并发布扩展包。

## 单测与集成

单测与集成分开：只有 `pkg/` 与 `cmd/` 的单元测试计入覆盖率，需要监听端口、真实 TLS 或跨组件装配的用例留在 `tests/integration/`。`internal/harness` 是只被测试导入的夹具，不是安装通道，`kosd` 只作为测试依赖。

覆盖率由 `make cover` 直接求和 `cover.out` 的分子/分母，按精确比例与 80% 比较，取整前判定；输出形如 `product coverage: <covered>/<total> statements = xx.xx%`。

## 源码布局

| 路径 | 内容 |
|---|---|
| `Dockerfile` | 通知控制器镜像（发布作业构建并推送） |
| `pkg/notification/` | 声明、对象与页面投影、投递控制器、凭据与记录 |
| `pkg/backend/` | 独立控制器的 mTLS 端点、原生读取与记录写入 |
| `cmd/kos-notification-pack/` | 打包入口 |
| `cmd/kos-notification-controller/` | 控制器进程入口 |
| `internal/harness/` | 测试夹具（不计覆盖） |
| `tests/integration/` | 包契约与私有端点证据 |
