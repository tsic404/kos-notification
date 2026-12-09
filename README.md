# kos-notification

KOS 系统应用：把事件与状态变化按订阅投递到外部渠道，并为每次投递尝试保留一条记录。本仓是该产品的独立扩展包——声明渠道、订阅与投递记录三个对象类和一个页面，经 kos-sdk 打包，以系统组件单独装载与卸载。

- 设计：`tsic/kos-design` 的 `kos-notification/`（范围、契约、验收、决策记录）。

## 贡献

| 贡献 | 声明 |
|---|---|
| 对象类 `Channel`、`Subscription`、`DeliveryRecord` | API 组 `notification.kos.tsic.top/v1`，集群作用域 |
| 控制器 `delivery` | 只写 `DeliveryRecord`；读核心组 `events` 与来源对象的状态条件 |
| 页面 `notification` | 渠道、订阅、投递记录三处展示项 |
| 对象角色 | 渠道与订阅：Owner 可写；投递记录：声明面只认会话角色，未声明写者（内核当前按 Owner 可写放行），本产品的写路径拒绝任何用户写记录 |
| 卸载保留 | 三个对象类均声明保留（`retention` 逐类 `keep`） |

渠道与订阅的创建、修改与删除走控制面 API 的对象路由（`/api/v1/resources/<Kind>`），页面声明这三类入口；投递记录没有用户入口。

渠道凭据只有一个写入入口——随渠道配置一起提交（`Writers.WriteChannel`），读取只返回是否已设置；凭据不出现在渠道与订阅对象、投递记录、日志、审计、组件状态与对象投影中（`KOSD-C-14`）。

## 产物结构

`packaging.Pack` 产出的归档只有固定条目：

- `manifest.json`：扩展声明（`KOSD-C-18` 的字段集合，SDK 校验；不新增字段、缺项不补默认值）
- `digest`：覆盖清单的摘要；本产品没有 UI 资产，摘要只覆盖清单
- `assets/…`：本产品没有

## 打包

```sh
make pack
# 等价于
go run ./cmd/kos-notification-pack -out dist/kos-notification-1.0.0.tar.gz
```

命令打印归档路径与 `digest: sha256:…`；装载请求把该摘要写进 `SystemComponent.spec.package.digest`。

## 装载与卸载

装载由创建系统组件发起：`spec.package.reference` 指向归档，`spec.package.digest` 是打包打印的摘要。内核按 `KOSD-C-17` 校验摘要、读声明并激活贡献；停用按 `KOSD-C-28` 撤下页面与对象类并保留对象；卸载按 `KOSD-C-29` 的声明保留数据并列入遗留清单。本仓的验收把打包产物交给内核的包读取路径，核对摘要、声明解析与逐类装载（`tests/integration/kosd-tc-155`）。

## 投递

控制器 `delivery` 每轮（`KOSD-C-06` 的单轮）读取已建立订阅、运行内核最近一小时的事件（`KOSD-C-64`）与来源对象的状态条件：

- 事件按来源对象与原因匹配；订阅建立之前的事件与状态变化不补发。
- 状态条件出现或取值变化时触发一次；同一观察状态重复调和不再触发。去重判据是可重放的：投递身份由条件值连同最后跃迁时刻构成，重复读取得到同一身份，跃迁（包括回退）得到新身份。
- 每条订阅的目标渠道各自投递；渠道不可达或未设置凭据都记为失败并给出原因，不影响同一订阅的其他渠道，也不影响其他订阅。
- 每次尝试写一条 `DeliveryRecord`（目标渠道、来源对象、尝试序号、结果与失败原因）；失败按有界重试（默认三次），到上限后保留最后一次原因并停止。记录集合按投递分组可读出尝试次数与终态。
- 投递请求体是 JSON：订阅名、渠道名、来源对象、触发类型（`Event` / `State`）、事件原因与发生时刻。记录由控制器写入；用户不能修改或删除，页面不提供入口。
- 控制器只写投递记录（声明中的 `manages` 与只开本扩展 API 组的 `scope`），不写内核对象，不建事件存储。

## 记录读取与保留

投递记录按来源的可见性读取，来源消失后仍保留（`NOTIFY-C-6`）。读取入口是 `RecordReader.Read`：

- 来源是应用时按该应用的可见性判定：Owner 恒可读；Member 在 `spec.visibility.members` 列名时可读；Guest 在 `spec.visibility.allowGuests` 为真时可读。
- 来源是非应用对象时只对 Owner 与拥有该对象的 Member 可读，Guest 不可读。
- 请求方看不到来源时读取被拒绝并给出原因（`RecordNotVisible`），不以空结果表示无记录。
- 来源对象与订阅被删除后记录保留并可读，返回值里的 `sourceExists` / `subscriptionExists` 标出它们已不存在。记录只保存来源的身份值，不持有阻塞式引用，所以来源删除不被记录挡住。
- 停用后记录保留、对象类不再被服务，因而没有新增记录；重新启用后恢复新增，已有记录不变。卸载按逐类保留声明保留三个对象类并把记录列入遗留清单。

## 跨仓接口落差（上报，不在本仓修补）

1. **记录写权限**：声明面的写者词表只有会话角色，且空的写者集合在打包序列化时被省略，所以「该类没有任何用户角色可写」（`NOTIFY-C-3`）在清单里无法表达。内核把未登记写者的扩展类按 `KOSD-C-59` 默认放行 Owner（`pkg/extension/registry.go`、`pkg/access/policy.go`）。本产品的写入路径仍拒绝任何用户写记录（`AllowWrite`），内核侧的强制需另行补齐。
2. **页面写入口的产品校验**：页面写入口走通用对象路由 `/api/v1/resources/<Kind>`，内核只校验对象身份、不解释扩展 spec（`pkg/controlplane/objects.go` 的 `normalizeExtension`），也没有调用产品写路径的钩子；`configuration.schema.channels` 同样没有框架消费者（`pkg/pages/form.go` 的 `FormOf` 读的是应用 `ConfigField`）。因此「不支持的渠道类型在创建与修改时被拒绝」与「凭据随渠道配置写入」在产品声明面上没有强制点，校验目前只在 `Writers.WriteChannel` / `Writers.WriteSubscription` 生效。
3. **记录读取的产品判定**：通用对象路由的读（`pkg/controlplane/server.go` 的 `handleGet` / `handleList`）返回存储中的扩展对象，不调用产品的读判定，也没有按 `KOSD-C-59` / `KOSD-C-64` 过滤扩展对象的钩子。记录可见性与「来源已不存在」标记因此只在 `RecordReader.Read` 生效；内核侧的强制需另行补齐。

4. **诊断包**：诊断包的采集入口与内容属于 `kos-diagnostics`，本仓只保证自身日志与声明面不含凭据；`NOTIFY-AC-5` 的诊断包面需在采集侧或独立安装验证中核对。

## 测试

```sh
go test ./pkg/... ./cmd/... -count=1   # 单元测试
go test ./tests/... -count=1 -v        # 集成测试
```

`make check` 执行构建、vet 与 `pkg/` + `cmd/` 单元测试（`-v` 逐例输出），并强制自有生产源码语句覆盖率不低于 80%；`make acceptance` 以详细输出运行 `tests/` 下的集成用例；CI 在 `pull_request` 与 `main` 上依次执行 `make check`、`make acceptance`、`make pack`。单测与集成分开：只有 `pkg/` 与 `cmd/` 的单元测试计入覆盖率，需要监听端口、真实 TLS 或跨组件装配的用例留在 `tests/integration/`。

### 覆盖率口径

- 指标：Go 原生 `-coverprofile` 的**语句覆盖率**。`go test` 以语句块为计数单位，不是逐物理行计数；本仓按该工具口径执行 ≥80% 的工单目标，差异在此注明。
- 范围：`./pkg/...` 与 `./cmd/...` 下全部非测试生产语句，包括一次都没命中的文件；零命中计入分母，不按包或文件豁免。`cmd/kos-notification-pack` 的打包、写出与失败路径和 `cmd/kos-notification-controller` 的 flag/装配入口都在范围内。
- 比较：`make cover` 直接由 `cover.out` 求和分子/分母，按精确比例与 80% 比较，取整前判定；输出形如 `product coverage: <covered>/<total> statements = xx.xx%`。
- 排除项（逐项）：`internal/harness` 是只被测试导入的夹具，不进入产品运行路径；`tests/` 是集成套件自身。基线与迁移后使用同一命令、同一范围。

### 单元测试（原生 Go 测试）

`NOTIFY-TC-1` 至 `NOTIFY-TC-7` 迁入产品包的原生单元测试（`package notification_test`），用例函数按 `<场景>__<可观察结果>` 命名，`NOTIFY-TC-N` / `NOTIFY-AC-N` 只作追溯注释：

| 用例 | 测试文件 |
|---|---|
| `NOTIFY-TC-1` | `pkg/notification/delivery_test.go` |
| `NOTIFY-TC-2` | `pkg/notification/matching_test.go` |
| `NOTIFY-TC-3` | `pkg/notification/configuration_test.go` |
| `NOTIFY-TC-4` | `pkg/notification/retry_test.go` |
| `NOTIFY-TC-5` | `pkg/notification/credential_test.go` |
| `NOTIFY-TC-6` | `pkg/notification/visibility_test.go` |
| `NOTIFY-TC-7` | `pkg/notification/delivery_detail_test.go` |

这些用例在 `pkg/` 覆盖率内执行。投递、重试与停发的规则通过注入的记录型发送器观察，不依赖回环 HTTP；控制面与集群夹具由 `internal/harness` 提供，它不是安装通道，`kosd` 只作为测试依赖。`cmd/` 下的两个命令各有单元测试，覆盖打包写出、摘要输出与 flag/装配失败路径。

### 判据的验证归属

- **本仓单测覆盖的产品规则**：触发器匹配与跃迁去重、有界重试与渠道/订阅隔离、每次尝试的实际记录与终态原因、渠道/订阅写入校验与凭据回读边界、页面声明的条目与投影（`Reporting.Read`）、记录读取权限与来源/订阅已删除标记、控制器声明只写投递记录且不声明桌面页或事件写者。
- **`kosd` 侧**：组件启停、页面与对象类的撤下、真实遗留清单由内核执行（`KOSD-C-28`、`KOSD-C-29`）。本仓只核对自身声明（页面条目、对象类、保留）；夹具内的启停/卸载状态不作为本仓单测判据。真实装卸只归独立安装验证，`tests/integration/kosd-tc-155` 只是进程内包契约夹具。
- **`kos-dashboard` 侧**：窄窗详情、托盘与桌面通知中心读取属于该仓验收（`DASH-C-79`）。本仓只断言页面不在 `desktop`、控制器只 `manages` 投递记录，不代替仪表盘的读屏行为。
- **跨仓接口落差**：见上节四项；产品的写路径与读判定在本仓测试内成立，内核侧强制不在本仓。
- **只能独立集成验证**：`NOTIFY-TC-8` / `NOTIFY-TC-9`（真实发行安装、真实目的地投递、后端故障与恢复、停用与卸载留存）以及 `NOTIFY-TC-10` / `NOTIFY-TC-11` 的入口与凭据保管端故障。本仓保留能隔离的规则单测，其余在独立安装环境按设计判据验证。
- **诊断包**：`NOTIFY-AC-5` 的诊断包面属于 `kos-diagnostics` 的采集产物，不在本仓树内；本仓验证自身日志与声明面不含凭据。

### 集成测试（保留）

| 用例 | 判据 |
|---|---|
| `tests/integration/kosd-tc-155` | 进程内包契约夹具：按摘要校验并解析声明、经内核包路径装载一次、卸载一次；贡献与声明一一对应；三个对象类按声明保留、保留数据进遗留清单；内核 kind 集合与能力基线不变；摘要不匹配拒绝装载。只给记录类置种子，不是真实集群装卸，不能代替 `NOTIFY-TC-8` / `NOTIFY-TC-9`。 |
| `tests/integration/private-endpoint` | 真实监听端口与 mTLS 握手：无客户端证书或另一 CA 签发的证书在握手时被拒；获准的客户端读 `/readyz` 并触发一轮 `/reconcile`；取消后端点退出且不再报告就绪。 |
| `tests/integration/private-endpoint/controlplane_test.go` | 出站 mTLS 正例：通知后端以自身客户端证书连接要求客户端认证的控制面 TLS 服务端，服务端核验到该证书、请求体与路径正确，回答被校验后返回。 |
