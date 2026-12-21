# 验收判据与用例归属

本页保留通知产品的验收判据和用例落点。执行记录与证据留在对应 PR/任务，不写进本页。

## 单测判据

`NOTIFY-TC-1` 至 `NOTIFY-TC-7` 是产品包的原生单元测试（`package notification_test`），用例函数按 `<场景>__<可观察结果>` 命名，`NOTIFY-TC-N` / `NOTIFY-AC-N` 只作追溯注释。

| 判据 | 用例 | 测试文件 |
|---|---|---|
| `NOTIFY-TC-1` | 投递与每次尝试的记录 | `pkg/notification/delivery_test.go` |
| `NOTIFY-TC-2` | 触发匹配、事件基线/窗口/快照与跃迁去重 | `pkg/notification/matching_test.go`、`pkg/notification/event_trigger_test.go` |
| `NOTIFY-TC-3` | 渠道/订阅配置与写入口 | `pkg/notification/configuration_test.go`、`pkg/notification/write_internal_test.go` |
| `NOTIFY-TC-4` | 有界重试、渠道/订阅隔离与 webhook 外发边界 | `pkg/notification/retry_test.go`、`pkg/notification/sender_test.go`、`pkg/backend/delivery_test.go` |
| `NOTIFY-TC-5` | 凭据写入与回读边界 | `pkg/notification/credential_test.go` |
| `NOTIFY-TC-6` | 记录可见性与来源保留 | `pkg/notification/visibility_test.go` |
| `NOTIFY-TC-7` | 记录详情与已删除标记 | `pkg/notification/delivery_detail_test.go` |

这些用例在 `pkg/` 覆盖率内执行。投递、重试与停发的规则通过注入的记录型发送器观察，不依赖回环 HTTP；控制面与集群夹具由 `internal/harness` 提供，它不是安装通道，`kosd` 只作为测试依赖。`cmd/` 下的两个命令各有单元测试，覆盖打包写出、摘要输出与 flag/装配失败路径。

## 集成判据

| 用例 | 判据 |
|---|---|
| `tests/integration/kosd-tc-155` | 进程内包契约夹具：按摘要校验并解析声明、经内核包路径装载一次、卸载一次；贡献与声明一一对应；三个对象类按声明保留、保留数据进遗留清单；内核 kind 集合与能力基线不变；摘要不匹配拒绝装载。只给记录类置种子，不是真实集群装卸，不能代替 `NOTIFY-TC-8` / `NOTIFY-TC-9`。 |
| `tests/integration/private-endpoint` | 真实监听端口与 mTLS 握手：无客户端证书或另一 CA 签发的证书在握手时被拒；获准的客户端读 `/readyz` 并触发一轮 `/reconcile`；取消后端点退出且不再报告就绪。 |
| `tests/integration/private-endpoint/controlplane_test.go` | 出站 mTLS 正例：通知后端以自身客户端证书连接要求客户端认证的控制面 TLS 服务端，服务端核验到该证书、请求体与路径正确，回答被校验后返回。 |

## 验证归属

- **本仓单测覆盖的产品规则**：触发器匹配与跃迁去重、有界重试与渠道/订阅隔离、每次尝试的实际记录与终态原因、渠道/订阅写入校验与凭据回读边界、页面声明的条目与投影（`Reporting.Read`）、记录读取权限与来源/订阅已删除标记、控制器声明只写投递记录且不声明桌面页或事件写者。
- **`kosd` 侧**：组件启停、页面与对象类的撤下、真实遗留清单由内核执行（`KOSD-C-28`、`KOSD-C-29`）。本仓只核对自身声明（页面条目、对象类、保留）；夹具内的启停/卸载状态不作为本仓单测判据。真实装卸只归独立安装验证，`tests/integration/kosd-tc-155` 只是进程内包契约夹具。
- **`kos-dashboard` 侧**：窄窗详情、托盘与桌面通知中心读取属于该仓验收（`DASH-C-79`）。本仓只断言页面不在 `desktop`、控制器只 `manages` 投递记录，不代替仪表盘的读屏行为。
- **跨仓接口落差**：见 [reference.md](../reference.md#跨仓接口落差) 的四项；产品的写路径与读判定在本仓测试内成立，内核侧强制不在本仓。
- **只能独立集成验证**：`NOTIFY-TC-8` / `NOTIFY-TC-9`（真实发行安装、真实目的地投递、后端故障与恢复、停用与卸载留存）以及 `NOTIFY-TC-10` / `NOTIFY-TC-11` 的入口与凭据保管端故障。本仓保留能隔离的规则单测，其余在独立安装环境按设计判据验证。
- **诊断包**：`NOTIFY-AC-5` 的诊断包面属于 `kos-diagnostics` 的采集产物，不在本仓树内；本仓验证自身日志与声明面不含凭据。

## 覆盖率口径

- 指标：Go 原生 `-coverprofile` 的**语句覆盖率**；`go test` 以语句块为计数单位，不是逐物理行计数。本仓按该工具口径执行 ≥80% 的工单目标，差异在此注明。
- 范围：`./pkg/...` 与 `./cmd/...` 下全部非测试生产语句，包括一次都没命中的文件；零命中计入分母，不按包或文件豁免。`cmd/kos-notification-pack` 的打包、写出与失败路径和 `cmd/kos-notification-controller` 的 flag/装配入口都在范围内。
- 排除项：`internal/harness` 是只被测试导入的夹具，不进入产品运行路径；`tests/` 是集成套件自身。
