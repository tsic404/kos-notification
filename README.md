# kos-notification

KOS 系统应用：把事件与状态变化按订阅投递到外部渠道，并为每次投递尝试保留一条记录。本仓是该产品的独立扩展包——声明渠道、订阅与投递记录三个对象类和一个页面，经 kos-sdk 打包，以系统组件单独装载与卸载。

本产品没有 UI 资产：页面由控制面外壳渲染，投递由控制面调度的独立控制器执行。面向需要把集群事件接到外部系统的使用者。

设计依据：`tsic/kos-design` 的 `kos-notification/`（内部资料，需授权访问；本页的上手步骤不依赖它）。

## 前置

- 可用的 KOS 控制面与桌面；控制面已带私有凭据入口（安装时生成的 mTLS 服务端与客户端证书）。
- 打包时给出 digest 固定的通知控制器镜像；包声明运行时，控制器由控制面按声明调度，不由本仓直接启动。
- 订阅来源所在命名空间在安装时被批准（`--application <ns>`）。控制器的读授权按命名空间授予，未批准的命名空间读不到事件。
- 有 Owner 角色：渠道与订阅只允许 Owner 写；投递记录没有用户写入口。
- 一个隔离的一次性接收端（HTTP 或 HTTPS）用于观察投递；不使用生产凭据或真实外发地址。
- 打包投递、安装与清理只用于隔离、干净、可复位的试用环境；包目录或组件已有同名制品时停止，不覆盖、不清理既有资源。

## 最短使用

```sh
go run ./cmd/kos-notification-pack \
  --controller-image <registry>/<image>@sha256:<digest> \
  --out dist/kos-notification-1.0.0.tar.gz
```

预期输出：

```text
package: dist/kos-notification-1.0.0.tar.gz
digest: sha256:<包摘要>
```

省略 `--controller-image` 时命令会警告“包没有声明控制器运行时”，该包不能投递；发布包必须带 digest 固定的镜像。

把归档放进控制面节点的包目录，按打印的摘要创建系统组件：

```yaml
apiVersion: kos.tsic.top/v1beta1
kind: SystemComponent
metadata:
  name: kos-notification
spec:
  package:
    reference: kos-notification-1.0.0.tar.gz
    digest: sha256:<包摘要>
```

本页最短步骤按 digest 固定控制器镜像安装。本片隔离自测没有 registry：控制器镜像为本地构建并导入节点，部署改用标签 + `IfNotPresent` 启动，包声明仍是 digest。因此真实 registry 的摘要拉取未验证，不能把本地启动方式当成文面安装路径。

组件 `phase: Ready` 且 `ControllerReady=True` 后，可以创建渠道与订阅。**从新事件到 `Delivered` 的隔离投递示例当前不可用**，不要按“写一条事件”操作。已核实原因：

1. 控制器的 `observes` 只声明 `Channel` 与 `Subscription`，未观察内核 `Event`；新事件不会单独启动一轮。渠道/订阅变更以及受管 `DeliveryRecord` 变化等调和来源仍可能启动一轮，但它们不是“新事件触发”的用户入口。
2. 只有一轮里出现匹配输入才会产生尝试；没有匹配时连失败记录也不会写入。
3. 事件还必须落在最近一小时内，且不早于订阅建立时刻。只新建事件不满足“启动一轮”这一条件。

本仓隔离自测中的一次 `Delivered` 是用控制面私有客户端手工调用控制器 `/reconcile` 得到的；该调用不是用户可用的触发入口，不能作为上手步骤或用户终点。通知页的渠道项只显示 `credentialSet`；通用对象读取返回不含凭据值的对象，也不返回 `credentialSet`。

完整安装、投递语义与失败排查见 [usage/install.md](usage/install.md) 和 [usage/delivery.md](usage/delivery.md)。

## 边界

- 渠道凭据随渠道配置一起提交；当前控制面对通知 `Channel` 特判，剥离 `spec.credential` 并写入控制面凭据存储。通知页读取只显示是否已设置，通用对象读取返回不含凭据值的对象。凭据不出现在渠道、订阅、投递记录、日志、审计或控件状态中（`KOSD-C-14`）。
- 每次尝试一条记录；产品写路径拒绝任何用户写记录，页面不提供入口，通用对象路由的强制缺口见 [reference.md](reference.md#跨仓接口落差)。记录按来源可见性读取，来源或订阅删除后记录保留。
- 三个对象类在卸载时都声明保留（`retention` 逐类 `keep`）。
- 不写内核对象，不建事件存储，不实现外部渠道协议。
- 已知跨仓接口落差见 [reference.md](reference.md#跨仓接口落差)；它们不在本仓修补。

## 验证状态

- 受测基线：k3d + k3s v1.31.5；控制面 `kosd@66dcbc85`，安装 `kosadm@597cdca`；运行观察的扩展包来自基线 `b819cb23949adc3454953ebb98e84a9daf99431a`（替代镜像与手工调和也属于基线观察），当前 head 只改 Markdown。
- 当前 head 打包：带控制器镜像打包 → `sha256:a236d761ae3c3b6ba331ae71833e72b54b6d0fc5e2cbf27c65a0f1f2b59e381c`，与基线内容同摘要。
- 已实测（基线运行）：组件 `Ready`、`ControllerReady=True`；通知页返回渠道、订阅与记录投影；用控制面私有客户端手工调用 `/reconcile` 后，接收端收到一次投递，记录为 `Delivered`。
- 不可用：受支持的“新事件触发投递”用户路径（见上节三条原因）。手工 `/reconcile` 只是隔离自测证据，不是用户入口。
- 未验证：真实外部渠道（非一次性接收端）、真实 registry 摘要拉取与桌面浏览器渲染。

## 文档

- 打包、安装、卸载与排查：[usage/install.md](usage/install.md)
- 渠道、订阅、投递与记录读取：[usage/delivery.md](usage/delivery.md)
- 贡献、制品、语义与跨仓落差：[reference.md](reference.md)
- 验收判据与用例归属：[verification/criteria.md](verification/criteria.md)
- 用户终点与证据形式：[verification/uat.md](verification/uat.md)
- 构建、测试与覆盖率：[development.md](development.md)

## 兼容旧入口

旧首页标题保留为跳转锚；内容已迁到右侧权威正文。

| 旧锚 | 新落点 |
|---|---|
| <a id="贡献"></a>贡献 | [reference.md#贡献](reference.md#贡献) |
| <a id="产物结构"></a>产物结构 | [reference.md#产物结构](reference.md#产物结构) |
| <a id="打包"></a>打包 | [usage/install.md#打包](usage/install.md#打包) |
| <a id="装载与卸载"></a>装载与卸载 | [usage/install.md#安装](usage/install.md#安装) |
| <a id="投递"></a>投递 | [reference.md#投递语义](reference.md#投递语义) |
| <a id="记录读取与保留"></a>记录读取与保留 | [reference.md#记录读取与保留](reference.md#记录读取与保留) |
| <a id="跨仓接口落差上报不在本仓修补"></a>跨仓接口落差（上报，不在本仓修补） | [reference.md#跨仓接口落差](reference.md#跨仓接口落差) |
| <a id="测试"></a>测试 | [verification/criteria.md](verification/criteria.md) |
| <a id="覆盖率口径"></a>覆盖率口径 | [verification/criteria.md#覆盖率口径](verification/criteria.md#覆盖率口径) |
| <a id="单元测试原生-go-测试"></a>单元测试（原生 Go 测试） | [verification/criteria.md#单测判据](verification/criteria.md#单测判据) |
| <a id="判据的验证归属"></a>判据的验证归属 | [verification/criteria.md#验证归属](verification/criteria.md#验证归属) |
| <a id="集成测试保留"></a>集成测试（保留） | [verification/criteria.md#集成判据](verification/criteria.md#集成判据) |
