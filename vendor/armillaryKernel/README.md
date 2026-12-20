# Armillary Kernel

[Armillary 总览](https://gitlab.rothmary.com/Armillary/Armillary/-/blob/main/README.md) · [协议](https://gitlab.rothmary.com/Armillary/Protocol/-/blob/main/README.md) · [服务端](https://gitlab.rothmary.com/Armillary/Server/-/blob/main/README.md) · [客户端](https://gitlab.rothmary.com/Armillary/Client/-/blob/main/README.md)

**Kernel 是服务端与原生客户端共用的 Rust 执行内核。** 在 Armillary 各仓中，它仅依赖 Protocol。执行规则由内核统一实现，数据库事务、网络传输和本机驱动由各端接入。

一个实际问题贯穿这些接口。用户已批准修改文件，设备完成写入后连接中断，再次收到同一调用时，怎样避免把修改执行两遍？

## 授权与资源范围

[Authority.rs](src/Authority.rs) 分别处理操作范围与资源授权。模型、配方和工作区是独立的资源类别。

- **求交集**　`Intersect` 取两侧都允许的范围。例如主体能访问工作区 A、B，应用密钥只允许 B、C，则有效范围仅有 B。
- **检查包含关系**　`Within` 判断一份授权是否完全落在另一份授权内，可用于检查委派边界。
- **检查单项资源**　`Grants` 判断指定标识是否在允许范围内。获得某项操作权限后，仍须检查目标资源。

授权限定可以做什么，审批确认这一次操作。执行前若目标或文件版本已经变化，原预览无法覆盖新的变更。[服务端审批流程](https://gitlab.rothmary.com/Armillary/Server/-/blob/main/README.md#授权审批与执行记录)负责保存等待状态和恢复执行。

## 工具派发与结果校验

[ToolDispatch.rs](src/ToolDispatch.rs) 的 `PreparedCall` 将调用、工具定义和可选的预览放在一起。`Dispatch` 依次执行以下检查。

1. **核对准备结果**　调用名与工具定义必须一致。若有预览，先校验预览。
2. **登记尝试**　通过 `ReceiptPort::Begin` 核验执行权限并登记调用。只有新登记的尝试进入 `BeforeDriver` 和 `Invoke`。
3. **校验结果**　核对调用标识、工具名和 `ToolResult` 结构。有预览的成功操作必须附带回执，回执必须匹配已确认的预览。
4. **记录或核实**　执行端保存结果。对需要核实副作用的工具，如果拿不到可信结果，内核返回 `Tool.EffectUnknown`，保留原调用标识供后续对账。

## 写入成功但未收到回执

服务端按原调用标识向执行端核对结果。若请求再次到达执行端，通用内核会先调用 `ReceiptPort::Begin`。[Attempts.rs](src/Attempts.rs) 定义了四种处理分支。

- **`Registered`**　新尝试已登记。只有这一分支会调用驱动。
- **`Completed`**　已有持久化结果，直接返回原回执。
- **`NotExecuted`**　执行端确认操作未执行，返回对应错误。
- **`Unknown`**　执行端无法确认操作结果，返回错误并保留待核实状态。

同一次写入超时，可能对应两种恢复路径。

- **回执已保存，应答丢失**　重放请求得到 `Completed`，调用方复用原结果。
- **文件已写入，进程在保存回执前退出**　重放请求可能得到 `Unknown`。此时需要核实文件的实际状态。

## 并发与工作区

| 约束 | 实现 | 需要保持的性质 |
| --- | --- | --- |
| 工作区占用 | [Workspace.rs](src/Workspace.rs) | 只有当前持有者能释放对应工作区 |
| 资源组准入 | [Resources.rs](src/Resources.rs) | 申请许可时检查容量、排队和等待上限 |
| 作业资源 | [JobResources.rs](src/JobResources.rs) | 将作业与持有的资源关联 |
| 并发及队列上限 | [Limits.rs](src/Limits.rs) | 明确允许的并发、排队规模和等待时长 |

[StableJson.rs](src/StableJson.rs) 保持用于摘要的序列化结果稳定。动态映射按键排序，具名结构体保留字段声明顺序。调整序列化时，需要分别检查两类输入，避免已有请求或快照的摘要发生变化。

## 构建与验证

使用 [rust-toolchain.toml](rust-toolchain.toml) 固定的工具链和 Python 3。仓库包含匹配的 Protocol 制品，可以单独验证。

```sh
python3 tools/checkBoundaries.py
cargo test --workspace --locked
```

检查回执语义时，优先阅读 [Attempts.rs](src/Attempts.rs) 中的 `OnlyNewAttemptsReachTheDriver` 和 `InterruptedAndUnrecordedAttemptsAreNeverRetried`。前者验证重复请求会复用已有结果，后者覆盖中断和回执记录失败。

[release.py](tools/release.py) 导出内核前会比对消费方与内核使用的 Protocol 修订。Server 和 Client 必须使用同一份内核制品。对应提交与文件摘要由集成仓库的[源码组合检查](https://gitlab.rothmary.com/Armillary/Armillary/-/blob/main/README.md#从协议追到执行端)核对。
