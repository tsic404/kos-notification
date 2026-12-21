# 渠道、订阅与投递

本页给出装好组件后的最小投递步骤和记录读取方式。安装见 [install.md](install.md)。

## 建立渠道

渠道是集群作用域对象，只允许 Owner 写。`spec` 是封闭对象，只接受 `type` 和 `configuration`；契约规定的凭据字段是 `configuration.bearerToken`，由产品写路径剥离并另存凭据；经该写路径保存时读回对象不含凭据值，通知页只显示是否已设置。当前正式写入口尚未接通，该保证不适用于经通用写入口直接写入的嵌套字段（见下）。

> **当前安装的正式写入口尚未接通新凭据字段的剥离。** 当前 `kosd` 的通用对象写入口（`POST /api/v1/resources/Channel`）只剥离旧字段 `spec.credential`，不调用本仓的产品写路径，因此不会剥离嵌套的 `spec.configuration.bearerToken`，也不执行本仓的产品字段校验。在 `kosd` 正式接通前，**不要在当前安装上通过该字段提交真实凭据**；本仓写路径的拒绝对照、保留/清除/替换规则和“凭据不落对象”只在单测与隔离夹具中验证，不能当作正式入口的证据。正式入口接通后，需在正式入口重新验证拒绝码、读回与秘密不落对象（`NOTIFY-C-1`、`NOTIFY-C-5`）。

以下 JSON 只示意 `NOTIFY-C-1` 的封闭字段形状，不是当前安装可用的凭据提交入口：

```json
{
  "apiVersion": "notification.kos.tsic.top/v1",
  "kind": "Channel",
  "metadata": {"name": "one-off-receiver"},
  "spec": {
    "type": "webhook",
    "configuration": {
      "endpoint": "https://receiver.example/hook",
      "bearerToken": "<契约示意占位符；当前正式入口未接通，勿填真实凭据>"
    }
  }
}
```

按 `NOTIFY-C-1` 契约，`endpoint` 必须是公网 HTTPS URI（DNS 名、端口省略或为 `443`、无用户信息/查询/片段、无 IP 字面量）；`bearerToken` 为 1–2048 字节的 RFC 6750 token 字符，也可提交 `null` 清除。修改时原 endpoint 不变且省略 token 保留原凭据，endpoint 改变且省略 token 清除原凭据；最终配置的任一路径段不得等于最终 token。写入前按最终配置整体校验，失败不部分保存。这些规则由本仓产品写路径 `Writers` 实现，当前正式入口不调用它，正式入口上的保存与拒绝行为待上游接通后验证。

唯一支持的渠道类型是 `webhook`，创建入口只列 `webhook`；未支持类型以 `channel_type_unsupported` 拒绝，缺必填、非法值、未知字段分别以 `channel_field_required`、`channel_field_invalid`、`channel_field_unknown` 拒绝并标出字段。上述拒绝码由本仓产品写路径给出，当前 `kosd` 通用对象写入口不调用它，正式安装上的字段校验与凭据剥离一并待上游接通。既有 `spec.kind`/`spec.endpoint` 形状保留可读，但不迁移、不发送；需新建合规渠道并修改订阅目标（同样须待上游接通后再提交真实凭据）。

## 建立订阅

订阅选择来源对象、原因集合和目标渠道；目标集合可为空，空集合读回为空且不产生投递尝试或记录。来源的命名空间必须已被安装批准。

```json
{
  "apiVersion": "notification.kos.tsic.top/v1",
  "kind": "Subscription",
  "metadata": {"name": "one-off-subscription"},
  "spec": {
    "source": {"kind": "Pod", "namespace": "default", "name": "probe"},
    "reasons": ["Probe"],
    "channels": ["one-off-receiver"]
  }
}
```

`POST /api/v1/resources/Subscription` 返回 `202` 与对象引用。

## 触发一轮投递

控制器按 `NOTIFY-C-2` 设计观察核心 `Event` 并自动触发新一轮；当前包声明的 `observes` 仍只有 `Channel` 与 `Subscription`，因为已发布的 `kos-sdk` 声明校验仍拒绝空组 `{"group":"","kind":"Event"}`，且 `kosd` 尚未实现核心事件观察投递。在该跨仓缺口修复前，新事件不会单独启动一轮；手工调用控制器 `/reconcile` 不是用户入口。

一轮只处理当时读到的匹配输入：

- 事件按来源对象与原因匹配；创建时间必须不早于订阅建立时间，且受理时满足 `0 ≤ 当前时间 - creationTimestamp < 1 小时`。同 UID 更新不延长窗口。
- 非空目标集合首次受理事件时建立 `triggerUID`（`(sourceEventUID, subscriptionUID)` 的 SHA-256）并冻结目标渠道 UID 快照；之后加渠道不加入已有触发。空集合不受理、不留标记；窗口内变为非空后，同 UID 新版本可受理。
- 状态变化在条件出现或取值变化时触发一次；同一状态重复调和不重复触发。
- 没有匹配输入、空目标或未匹配时，本轮不产生尝试，也不写失败记录。

匹配触发后，每个目标渠道的首次尝试先持久化 `Pending` 记录，再执行发送。接收端收到的请求体只含两个非空字符串：

```json
{
  "triggerUID": "…",
  "sourceUID": "…"
}
```

发送前每次重新解析目的地的全部 A/AAAA 结果，按锁定的 IANA 特殊用途地址表检查；任一地址越界记 `webhook_destination_forbidden`，解析失败记 `webhook_transport_failed`，TLS 校验失败记 `webhook_tls_failed`，这些路径不发起 HTTP 请求。投递不跟随重定向；HTTP 非 2xx 记 `webhook_http_rejected`。请求带 `Authorization: Bearer <凭据>`；接收端返回 2xx 即成功。每次尝试写一条 `DeliveryRecord`，失败按有界重试（默认三次），到上限后保留最后一次原因并停止。

记录含 `triggerUID`、`sourceEventUID`（事件触发）、`triggerChannelUIDs`（事件触发的排序去重快照）、来源/订阅/渠道/尝试 UID、尝试序号、发生时间、结果与失败原因。凭据失败原因取控制面响应码（如 `credential_use_forbidden`、`credential_target_mismatch`、`channel_credential_missing`）或 `credential_transport_failed`、`credential_attempt_expired`。

## 读取投递记录

页面读取：

```sh
curl -H "Authorization: Bearer <session-token>" \
  http://<control-plane>/api/v1/pages/notification
```

`delivery-records` 项返回当前账号可见的每次尝试记录，并给记录加 `sourceExists` / `subscriptionExists` 标记。通用对象读取是另一个入口，需要 `apiVersion` 指名扩展组：

```sh
curl -H "Authorization: Bearer <session-token>" \
  'http://<control-plane>/api/v1/resources/DeliveryRecord?apiVersion=notification.kos.tsic.top/v1'
```

三个入口的可观察结果不同：

- **通知页 `/api/v1/pages/notification`**：过滤当前账号无权查看的记录（直接不显示，不以错误表示“不可见”）；可见记录带 `sourceExists` / `subscriptionExists`。
- **产品 `RecordReader.Read`**：看不到来源时返回 `RecordNotVisible` 错误，不以空结果表示无记录；这是产品接口的结果，不是页面或通用对象路由的行为。
- **通用对象 GET/LIST `/api/v1/resources/DeliveryRecord`**：返回存储中的记录，不执行本产品的可见性过滤，也不加存在标记。

记录是只读的：产品写路径拒绝任何用户修改或删除，页面不提供入口；通用对象路由的强制缺口见 [reference.md](../reference.md#跨仓接口落差)，不能把只读承诺套到该入口。清理时不要删除记录；丢弃或复位隔离环境即可。停用后记录保留，重新启用后恢复新增；卸载按逐类保留声明保留对象并列入遗留清单。
