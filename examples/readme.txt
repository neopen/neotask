NeoTask 示例索引（examples/）

运行方式：
    python examples/00_quick_start.py
    python examples/99_all_features.py

文件                     主题            说明
00_quick_start.py        快速入门        最少代码跑通第一个任务
01_simple.py             基础使用        提交多个任务并用 wait_all 等待结果
02_context_manager.py    上下文管理器    使用 with 自动 start/shutdown
03_priority.py           优先级队列      CRITICAL/HIGH/NORMAL/LOW 出队顺序（确定性演示）
04_events.py             事件回调        created/started/progress/completed/failed/cancelled
05_cron_tasks.py         Cron 任务       表达式解析、下次执行时间、注册与取消
06_delayed_tasks.py      延时任务        延时/定点执行、取消与精度说明（约 4 秒）
07_batch.py              批量任务        submit_batch + wait_all + 吞吐量统计
08_periodic.py           周期管理        暂停/恢复/取消、max_runs 上限（约 8 秒）
09_retry_and_cancel.py   重试和取消      自动重试、手动重试（retry）、排队任务取消
10_task_query.py         任务查询        状态/结果/完整信息/统计/健康状态
11_sqlite_persistence.py SQLite 持久化   进程重启后仍能查到历史任务
12_timeout.py            任务超时        task_timeout 超时失败与错误信息
13_benchmark.py          性能自测        用自己的 executor 对比并发度下的吞吐/延迟
14_event_backpressure.py EventBus 背压   有界队列丢弃策略、慢回调监控与隔离（约 2 秒）
15_low_jitter_delay.py   低抖动延时      延迟队列 vs 时间轮的触发精度对比（约 3 秒）
16_custom_task_id.py     外部任务 ID     业务自持 task_id、task_exists 与幂等重提交
17_business_failure.py   业务失败上报    report_failure 登记原因、跳过自动重试、事件携带 reason
18_cost_tracking.py      成本采集        report_cost 上报用量、单任务明细与 get_cost_summary 聚合
19_parent_child.py       父子任务        parent_task_id 关联、get_children/get_parent 查询与汇总
20_checkpoint.py         断点续跑        save_checkpoint/load_checkpoint、重试恢复与 task.checkpointed
21_blackboard.py         本地上下文      Memory 后端 context_set/get/delete、TTL 与非 Memory 显式报错
22_metrics.py            轻量监控        get_metrics 快照（队列深度/最早等待/重试）、on_metrics 周期推送
23_human_in_the_loop.py  人工介入        wait_for_signal/pool.signal、WAITING 状态、等待超时
24_metrics_exporter.py   指标导出        MetricsExporter.render/render_async 与 attach 到 FastAPI（不监听端口）
25_group_limits.py       分组限流        按 group 限制并发与启动速率、准入重新入队与分组指标
26_reliable_events.py    可靠持久事件    事件原子落库、进度事件、重试/死信重放与重启续读
27_idempotency_and_query.py 幂等与查询    v1.7 幂等键、结构化字段/查询、结构化错误与 wait_all 视图
28_custom_executor.py      执行扩展点    v1.8 注册自定义执行器、构造期选项与逐任务透传选项
29_multiprocess.py         多进程部署    v1.9 control+workers、共享 Redis 队列/锁、聚合状态与优雅停机
30_fastapi_embed.py         FastAPI 嵌入    v1.10 async 端点与同步线程端点、snapshot、current_task、阶段进度（需 .[ui]）
31_agent_chain.py           智能体任务链    v1.10 wait_for_result 串联生成→审核→发布（best-effort，非持久 DAG）
32_progress_steps.py        进度子步骤      v1.10 report_progress(step/total_steps) 与 task.progress 事件
33_dependency_chain.py      依赖与任务链    v1.11 depends_on、submit_chain、父结果注入与 explain_task 阻塞说明
34_retry_policy.py          重试策略        v1.11 RetryPolicy 指数退避封顶、冲突校验与 explain_task 重试说明
35_executor_routing.py      执行器路由      v1.12 注册自定义路由执行器，按逐任务 executor_options 选择 inline/thread 策略
36_local_fan_in.py          轻量 fan-in     v1.12 进程内等待多个父任务成功后普通提交子任务（非持久化配方）
37_streaming_results.py     流式结果回收    v1.13 批量提交 + as_completed/iter_results_async 乱序完成与失败视图
38_budget_guard.py          预算护栏        v1.13 max_cost/max_tokens 越界 BUDGET_EXCEEDED、成本保留与 remaining_budget
39_retry_classification.py  重试分类        v1.13 普通异常 / NonRetryableError / 可重试业务失败三档对比
40_flow_mixed_transport.py  v2.0 混合传输    入站 MQ + Webhook 出站/注册 + 执行协调四端口示例（含指标输出）
41_flow_port_resilience.py  v2.0 端口降级    单端口故障不阻塞本地执行与其他端口，展示错误与死信指标
42_verify_reflect_recipe.py 验证反思配方   v1.14 @with_verifier 组合 submit_chain、checkpoint 回退与重试分类
99_all_features.py       完整演示        即时+优先级+批量+事件+进度+统计+定时（约 7 秒）

说明：
- 示例默认使用 memory 存储；需要持久化时参考 11_sqlite_persistence.py。
- 周期/Cron 任务在 memory 模式下重启会丢失，生产环境请使用 sqlite 或 redis。
- 延时任务按截止时间提升、入队事件即时唤醒 Worker，触发开销通常在几十毫秒内（精度对比见 15_low_jitter_delay.py）。
- 任务依赖是单父、同存储的线性原语（见 33_dependency_chain.py）：子任务阻塞期间仍为 PENDING，
  用 explain_task() 查看 blocked/父状态；不是 DAG，多父扇入与跨节点依赖归 2.0 / 伴随包。
- 存储迁移/备份/恢复使用 neotask backup / restore / migrate（随包发布）；仓库内 scripts/storage_*.py
  为兼容入口。memory → SQLite/Redis 需在源进程内调用 scripts/migrate_memory_*.py 的函数。
