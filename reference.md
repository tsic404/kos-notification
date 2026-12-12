# 参考：贡献、制品、语义与跨仓落差

本页保留从首页移出的实现与契约细节。读者入口与最短示例见 [README.md](README.md)。

## 贡献

| 贡献 | 声明 |
|---|---|
| 对象类 `Channel`、`Subscription`、`DeliveryRecord` | API 组 `notification.kos.tsic.top/v1`，集群作用域 |
| 控制器 `delivery` | 只写 `DeliveryRecord`；读核心组 `events` 与来源对象的状态条件 |
| 页面 `notification` | 渠道、订阅、投递记录三处展示项 |
| 对象角色 | 渠道与订阅：Owner 可写；投递记录：声明面只认会话角色，未声明写者（内核当前按 Owner 可写放行），本产品的写路径拒绝任何用户写记录 |
| 卸载保留 | 三个对象类均声明保留（`retention` 逐类 `keep`） |

渠道与订阅的创建、修改与删除走控制面 API 的对象路由（`/api/v1/resources/<Kind>`），页面声明这三类入口；投递记录没有用户入口。

渠道凭据的写入与回读按入口区分：产品写路径 `Writers.WriteChannel` 随渠道配置提交；控制面通用写入口对通知 `Channel` 剥离 `spec.credential` 并另存；通用 GET/LIST 返回不含凭据值的对象，通知页投影显示 `credentialSet` 布尔。凭据不出现在渠道与订阅对象、投递记录、日志、审计、组件状态与对象投影中（`KOSD-C-14`）。

## 产物结构

`packaging.Pack` 产出的归档只有固定条目：

- `manifest.json`：扩展声明（`KOSD-C-18` 的字段集合，SDK 校验；不新增字段、缺项不补默认值）
- `digest`：覆盖清单的摘要；本产品没有 UI 资产，摘要只覆盖清单
- `assets/…`：本产品没有

## 投递语义

控制器 `delivery` 每轮（`KOSD-C-06` 的单轮）读取已建立订阅、运行内核最近一小时的事件（`KOSD-C-64`）与来源对象的状态条件：

- 事件按来源对象与原因匹配；订阅建立之前的事件与状态变化不补发。
- 状态条件出现或取值变化时触发一次；同一观察状态重复调和不再触发。去重判据是可重放的：投递身份由条件值连同最后跃迁时刻构成，重复读取得到同一身份，跃迁（包括回退）得到新身份。
- 每条订阅的目标渠道各自投递；渠道不可达或未设置凭据都记为失败并给出原因，不影响同一订阅的其他渠道，也不影响其他订阅。
- 每次尝试写一条 `DeliveryRecord`（目标渠道、来源对象、尝试序号、结果与失败原因）；失败按有界重试（默认三次），到上限后保留最后一次原因并停止。记录集合按投递分组可读出尝试次数与终态。
- 投递请求体是 JSON：订阅名、渠道名、来源对象、触发类型（`Event` / `State`）、事件原因与发生时刻。记录由控制器写入；用户不能修改或删除，页面不提供入口。
- 控制器只写投递记录（声明中的 `manages` 与只开本扩展 API 组的 `scope`），不写内核对象，不建事件存储。

## 记录读取与保留

投递记录按来源的可见性读取，来源消失后仍保留（`NOTIFY-C-6`）。读取入口是 `RecordReader.Read`；具体可见性规则与删除后的 `sourceExists` / `subscriptionExists` 标记见 [usage/delivery.md](usage/delivery.md#读取投递记录)。记录只保存来源的身份值，不持有阻塞式引用，所以来源删除不被记录挡住。

停用后记录保留、对象类不再被服务，因而没有新增记录；重新启用后恢复新增，已有记录不变。卸载按逐类保留声明保留三个对象类并把记录列入遗留清单。

## 跨仓接口落差

以下四项已上报，不在本仓修补。它们影响用户看到的强制点，阅读实现或验收时应按现状理解。

1. **记录写权限**：声明面的写者词表只有会话角色，且空的写者集合在打包序列化时被省略，所以「该类没有任何用户角色可写」（`NOTIFY-C-3`）在清单里无法表达。内核把未登记写者的扩展类按 `KOSD-C-59` 默认放行 Owner（`pkg/extension/registry.go`、`pkg/access/policy.go`）。本产品的写入路径仍拒绝任何用户写记录（`AllowWrite`），内核侧的强制需另行补齐。
2. **凭据写入与读取按入口分开（受测内核 `66dcbc85`）**：通用对象写入口对通知 `Channel` 判 `channelClass` 后调用 `takeChannelCredential`（`pkg/controlplane/channel_credential.go:25`），剥离 `spec.credential` 并写入控制面凭据存储；通用对象 GET/LIST 返回所存对象（`pkg/controlplane/server.go:569`），不含凭据值，也不返回 `credentialSet`。`credentialSet` 是通知页投影的字段：`pkg/panel/notification_page.go:85` 查凭据存储后生成。其余产品字段校验（非 webhook 类型、订阅字段）仍只在产品写路径；通用路由不调用它们，不等于该路由只检查对象身份。
3. **记录读取按入口分开**：通知页的 `delivery-records` 项在 `pkg/panel/notification_page.go:127` 过滤当前账号无权查看的记录，并给可见记录加 `sourceExists` / `subscriptionExists` 标记；它不以读错误表示“记录不可见”。通用对象 GET/LIST（`pkg/controlplane/server.go` 的 `handleGet` / `handleList`）返回存储中的扩展对象，不执行本产品的可见性过滤，也不加这些标记。`RecordNotVisible` 是产品 `RecordReader.Read` 的结果，只适用于该入口。内核侧强制需另行补齐。
4. **诊断包**：诊断包的采集入口与内容属于 `kos-diagnostics`，本仓只保证自身日志与声明面不含凭据；`NOTIFY-AC-5` 的诊断包面需在采集侧或独立安装验证中核对。
