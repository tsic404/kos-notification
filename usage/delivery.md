# 渠道、订阅与投递

本页给出装好组件后的最小投递步骤和记录读取方式。安装见 [install.md](install.md)。

## 建立渠道

渠道是集群作用域对象，只允许 Owner 写。凭据作为渠道配置的一部分提交；控制面剥离并另存凭据，通用对象读取返回不含凭据值的对象，通知页只显示是否已设置。

```json
{
  "apiVersion": "notification.kos.tsic.top/v1",
  "kind": "Channel",
  "metadata": {"name": "one-off-receiver"},
  "spec": {
    "kind": "webhook",
    "endpoint": "https://receiver.example/hook",
    "credential": "{\"token\":\"<一次性凭据>\"}"
  }
}
```

`POST /api/v1/resources/Channel` 返回 `202` 与对象引用。`credential` 必须是一个 JSON 对象字符串；写入成功后它不会留在渠道对象里，控制面把它写入凭据存储，并在对象上保留一个随凭据变化的修订摘要。通用对象 GET 返回该对象（无凭据值，也没有 `credentialSet`）；`credentialSet` 只出现在通知页的渠道项里。

当前唯一支持的渠道类型是 `webhook`；产品写路径拒绝其他类型，页面不提供创建入口。通用对象路由只特判 `Channel` 的凭据处理，不调用产品其余字段校验（见 [reference.md](../reference.md#跨仓接口落差)）。

## 建立订阅

订阅选择来源对象、原因集合和目标渠道，至少一个渠道。来源的命名空间必须已被安装批准。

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

当前没有受支持的“新事件自动投递”入口。控制器声明的 `observes` 只有 `Channel` 与 `Subscription`，未观察内核 `Event`；新事件不会单独启动一轮。控制器同时 `manages: DeliveryRecord`，渠道/订阅变更以及受管记录变化等调和来源仍可能启动一轮；这些都不是新事件触发的用户入口。一轮只处理当时读到的匹配输入：

- 事件按来源对象、订阅的原因列表（空列表接受所有原因）与发生时刻判定；时刻必须在最近一小时内，且不早于订阅建立时刻。
- 状态变化按来源对象、非空条件与最近跃迁时刻判定，不看原因列表。
- 没有匹配输入时，本轮不产生尝试，也不写失败记录。

因此这条路径不能证明新事件会启动一轮；若其它调和轮次恰好读到该事件，仍可能产生 `Delivered`。只有在排除其它调和轮次时，“无记录”才可以作为观察。本仓隔离自测中的投递是用控制面私有客户端手工调用控制器 `/reconcile` 得到的，不是用户可用入口。若一轮被触发且存在匹配事件，接收端会收到：

```json
{
  "subscription": "one-off-subscription",
  "channel": "one-off-receiver",
  "source": {"kind": "Pod", "namespace": "default", "name": "probe"},
  "kind": "Event",
  "reason": "Probe",
  "at": "…"
}
```

投递请求带 `Authorization: Bearer <凭据>`；接收端返回 2xx 即成功，其他状态记为失败并保留原因。每次尝试写一条 `DeliveryRecord`；失败按有界重试（默认三次），到上限后保留最后一次原因并停止。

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
