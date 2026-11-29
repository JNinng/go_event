// Package event 是后端无关的事件生产/消费库（core）：提供广播消费
// （发完即忘，上游无感）与认领消费（key + 有效期 + 心跳 + 完成标记）
// 两种消费方式，与有参（强类型）/无参事件正交；支持分布式多实例与
// 进程内就近消费。
//
// 能力面与语义的单一事实源是 docs/design.md 与 docs/adr/；签名见
// docs/api.md。必选接口面只有 Driver 一个（单次原子操作，最小缝合点），
// 全部编排逻辑在本包的 Runner 完成；延迟投递、合并投递与分区公平
// （WithDeliverAt / WithCoalesceKey / WithPartitionKey：定时投递、同键
// 最新一次消费、认领拾取按分区内位次交错）为信封可选字段、全后端同形
// 实现；查询面 Inspector、管理面 Admin、事务性入队与跨实例唤醒为可选面，
// 按能力探测或后端构造接入；依赖经构造函数显式注入，无包级可变状态。
package event
