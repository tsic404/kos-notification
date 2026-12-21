# 打包、安装、卸载与排查

本页给出通知组件的完整安装步骤。最短示例见 [../README.md](../README.md)。

本页的打包投递、安装与清理只用于隔离、干净、可复位的试用环境；包目录或系统组件已有同名制品时停止，不覆盖、不清理既有资源。

## 打包

发布包必须声明 digest 固定的控制器镜像：

```sh
go run ./cmd/kos-notification-pack \
  --controller-image registry.example/kos-notification-controller@sha256:<digest> \
  --out dist/kos-notification-1.0.0.tar.gz
```

命令打印归档路径与 `digest: sha256:…`。`--controller-image` 省略时只写一条警告，包不声明控制器运行时，安装后只有对象类与页面，没有投递。

归档只有固定条目：`manifest.json`（扩展声明）与 `digest`（覆盖清单的摘要）；本产品没有 UI 资产。

## 安装

1. 先确认包目录与系统组件没有同名制品；存在时停止，不要覆盖：

   ```sh
   test ! -e /var/lib/kosd/packages/kos-notification-1.0.0.tar.gz
   ```

   确认后把归档复制到控制面节点的包目录：

   ```sh
   install -m 0644 dist/kos-notification-1.0.0.tar.gz /var/lib/kosd/packages/
   ```

2. 创建系统组件，`reference` 用文件名，`digest` 用打包打印的值：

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

3. 等 `phase: Ready`、`PackageVerified=True`、`ContributionsLoaded=True`、`ControllerReady=True`。控制器就绪表示安装已登记运行实例，并能通过私有 mTLS 端点完成一轮调用。

4. 给控制器批准命名空间。订阅来源所在命名空间必须在安装时作为 `--application` 给出；否则控制器读不到该命名空间的事件，投递不会发生。

当前正式入口尚未接通新渠道凭据写路径：`kosd` 通用写入口只剥离旧 `spec.credential`，不剥离 `spec.configuration.bearerToken`，因此不要在正式安装上提交真实凭据，直到上游接通（见 [delivery.md](delivery.md) 与 [reference.md](../reference.md#跨仓接口落差)）。

## 卸载与停用

- 停用按 `KOSD-C-28` 撤下页面与对象类并保留对象；重新启用后恢复新增，已有记录不变。
- 卸载按 `KOSD-C-29` 的声明保留三个对象类，并把记录列入遗留清单。
- 删除系统组件不会删除渠道、订阅与投递记录。投递记录只读，用户不能删除；测试结束后删除本次创建的渠道与订阅，记录保留到隔离环境被丢弃或复位。不要用通用对象路由删除记录。

## 排查

| 现象 | 检查 |
|---|---|
| `ControllerReady=False` | 包是否声明了 digest 固定的控制器镜像；控制面能否拉取；私有 mTLS 端点是否就绪。 |
| 页面出现但没有投递记录 | 当前没有受支持的事件触发入口；确认是否有渠道/订阅等调和来源启动了一轮，以及该轮是否读到匹配输入。无匹配时不会产生尝试或记录。 |
| 记录失败原因为 `channel_credential_missing` | 渠道写入是否带上了凭据；控制面的渠道凭据存储是否已接线。 |
| 渠道读取不显示值 | 通知页的渠道项只显示 `credentialSet`；通用对象读取返回所存对象，现状只保证不返回经正式入口剥离的旧 `spec.credential` 值，也不返回 `credentialSet`，不隐藏当前通用写入口未剥离的嵌套 `spec.configuration.bearerToken`；正式入口接通前不要提交真实凭据。 |
| 接收端收到 4xx/5xx | 投递按失败记录原因并有界重试；接收端必须返回 2xx。 |
| 投递记录不可见 | 通知页过滤无权记录；`RecordNotVisible` 只在产品 `RecordReader.Read` 出现；通用对象路由不做本产品过滤。 |
