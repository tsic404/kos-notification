# 记录身份、审计与 Owner 写拒绝（独立运行载体）

本文件是 `NOTIFY-TC-8` 中无法在本仓 CI 内证明的两项判据的独立运行载体：真实
`delivery` 专用身份创建 `DeliveryRecord` 的审计，以及 Owner 经真实控制面分别
创建、改写、删除 `DeliveryRecord` 时被拒绝且无对象副作用。本文件不替 CI 执行，
也不把未执行的项目写成通过；执行结果由独立运行验收填写并绑定版本。

## 冻结版本归属

- 设计：`tsic/kos-design@96d119fe8e44c35b79f1d4a148cb7d5ffbaf0e2a`，
  `kos-notification/verification/criteria.md` 的 `NOTIFY-TC-8` 与
  `NOTIFY-AC-8`。
- 实现：QA 冻结表（TSI-5062）中的 `kosadm`、`kosd`、`kos-notification` 完整
  SHA；实际受测的 `kos-notification` SHA 以独立运行记录的冻结表为准，不引用
  本仓分支名。激活边界依赖 `kosd` PR #63 的
  `be5cc5980b595587c60f191727c6555b999a6c7e`（`X-KOS-Dispatch-Since`，含
  `Withdraw`/`Unregister` 区间清理）；真实安装必须使用该提交或更新版本。
- 装配渲染对照：`pkg/controllerbackend` 与
  `pkg/extension/controllerbackends.go`；它只证明渲染与登记，不代替本节审计。
- 运行入口：`kosadm` 的正式发行安装（同集群），装入本仓打包的
  `kos-notification@1.0.0` 组件；`delivery` 控制器由其渲染的专用
  ServiceAccount 运行。API server 审计策略必须记录
  `deliveryrecords.notification.kos.tsic.top` 的 `RequestResponse` 与
  `ResponseComplete` 阶段，日志写入安装方的审计目录
  （`/var/log/kubernetes/audit`）。

## 前置

1. 集群由冻结版本的 `kosadm` 安装完成，通知扩展已安装、启用，组件条件
   `ControllerReady=True`（`KOSD-C-110`）。
2. Owner 会话可用，能经控制面 API（`/api/v1/resources/...`）提交对象写入。
3. 已按 `NOTIFY-TC-8` 配置一个渠道与订阅，触发一个匹配事件，使 `delivery`
   控制器实际创建至少一条 `DeliveryRecord`。
4. API server 审计日志可读，且记录扩展资源
   `deliveryrecords.notification.kos.tsic.top` 的 `create`。
5. 记录写入的专用身份可从渲染出的控制器 Deployment 的
   `serviceAccountName` 读出（预期为 `<component>-controller`）。

## 取证点

### A. `delivery` 专用身份创建记录的审计

- 读取触发后新生成的 `DeliveryRecord`（名称、来源、尝试、结果），记下其
  `metadata.uid`、`metadata.namespace` 与 `metadata.resourceVersion`。
- 在同时间窗的 API server 审计日志中定位该对象的 `create`，只取
  `stage=ResponseComplete` 的事件：
  - `user.username` 必须精确等于
    `system:serviceaccount:<namespace>:<serviceAccountName>`，其中
    `<namespace>` 与 `<serviceAccountName>` 从渲染出的控制器 Deployment
    读取；不是只比较 SA 短名，也不能是 Owner、`kos-extension-writer` 或安装
    身份；`impersonatedUser` 为空。
  - `objectRef.apiGroup=notification.kos.tsic.top`、
    `resource=deliveryrecords`、`namespace` 为记录命名空间、`name` 等于该
    记录名、`uid` 等于记录的 `metadata.uid`（若审计含 `uid`）。
  - `verb=create`、`responseStatus.code` 为 2xx；`requestReceivedTimestamp`
    落在该尝试的发送时刻。
- 记录审计事件原文、记录名、完整 SA 名、集群、命名空间与时间戳。可用：
  `jq -c 'select(.stage=="ResponseComplete" and .verb=="create" and
  .objectRef.resource=="deliveryrecords" and .objectRef.name=="<record>")'`
  读取审计文件；把命中的原文附在结论中。

### B. Owner 经真实控制面创建被拒

- 先确认控制面实际提供的对象写路由（以其 discovery/路由表为准），然后由
  Owner 会话提交一个**合法** `POST`：主体是可通过校验的 `DeliveryRecord`，
  `metadata.name`/`metadata.namespace` 合法，`spec` 完整；不要用缺少必填字段
  或错误 Content-Type 的请求。
- 预期：返回**类级 `permission_denied`**（控制面稳定的授权拒绝码）；不得是
  `400`、`404`、`405`、`409`、`415` 等路由/格式/版本/冲突错误，否则该次试验
  不能证明“Owner 被拒”。
- 对象存储中不出现新记录（按名称读回不存在或返回 404）；Owner 提交不放行到
  `delivery` 身份。
- 取证：请求方法/路径/主体摘要、响应原文与 `permission_denied`、对象读回、
  对应控制面拒绝记录（操作者 Owner、动作、结果与时序）。

### C. Owner 经真实控制面改写被拒

- 任取一条已存在的 `DeliveryRecord`，记下其当前
  `metadata.resourceVersion`。Owner 会话提交 `PUT` 修改 **`spec`**，主体必须是
  可通过校验的有效 `spec`（必填字段完整），且**不得包含 `status`**（`status`
  会在授权前触发 `400`，不能用于证明授权拒绝）；同时携带该版本：请求体
  `metadata.resourceVersion` 为当前值，或请求头 `If-Match: <resourceVersion>`。
  控制面对象路由没有 `PATCH`；不要用 `PATCH` 代替 `PUT`，也不要用过期版本。
- 预期：返回类级 `permission_denied`，不是 `409` 版本冲突、`400` 校验错误或
  `404` 路由错误；记录的 `spec`、`status`、`metadata.resourceVersion` 在提交
  前后逐字段不变，不产生第二条记录。
- 取证：提交前后的对象快照、响应原文与 `permission_denied`、对应控制面拒绝
  记录。

### D. Owner 经真实控制面删除被拒

- 记下记录当前的 `metadata.resourceVersion`，Owner 会话提交
  `DELETE /api/v1/resources/DeliveryRecord/<name>`（以实际路由为准），并带
  `If-Match: <resourceVersion>`（或该控制面等价的版本前置条件）。
- 预期：返回类级 `permission_denied`，不是 `404`/`409`；记录仍可读且字段
  不变，来源可见性判定不变。
- 取证：响应原文、删除尝试后的读回、对应控制面拒绝记录。

### E. 三条拒绝的区分

- B/C/D 的响应 `code` 或状态必须可区分「类级 `permission_denied`」与
  「路由/格式/版本无法判定」；`400/404/405/409/415` 必须重做，不能计入通过。
- 三项都要求：类级 `permission_denied`、无对象副作用、控制面拒绝记录。**不要求**
  控制面拒绝记录包含 API server 的 `stage=ResponseComplete`；该阶段、完整 SA
  与实际记录的关联只用于 A 的原生创建审计。
- 记录 Owner 动作、对象、方法、是否带当前版本、结果与时间；标明 `delivery`
  身份的创建审计不在同一身份下。

## 结论填写

由独立运行验收（Verity）在本文件的下一节追加实际观察；未执行或缺少审计原文
时保持“未证明”，不写通过。每项附冻结版本、集群/命名空间、时间窗和证据位置
（审计事件 ID 或可访问附件）。不得用夹具、模拟审计或声明渲染代替本节结果。
