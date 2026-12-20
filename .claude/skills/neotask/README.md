# NeoTask Skill

Code assistance skill for **NeoTask** — a lightweight Python asynchronous task queue manager.

## What it does

Helps Claude write, explain, and debug code that uses the `neotask` library. Covers:

- Instant task submission and result waiting (`TaskPool`)
- Scheduled tasks: delayed, periodic, and Cron-based (`TaskScheduler`)
- Configuration patterns and storage backend selection
- Event callbacks and monitoring setup
- Error handling and retry strategies
- Single-parent task dependencies, chained submission, retry policies (`RetryPolicy`),
  task explanations (`explain_task`) and `PENDING`-only priority updates (v1.11)
- Production config presets (`TaskPoolConfig.production` / `SchedulerConfig.production`),
  event-driven `wait_all` + `wait_any`, and executor-routing / process-local fan-in recipes (v1.12)
- Streaming result collection `iter_results_async` / `as_completed` and internal `get_many`
  batch reads (v1.13 C1)
- Per-task budget guard (`max_cost` / `max_tokens`), `BUDGET_EXCEEDED`,
  `explain_task` budget section and `remaining_budget()` (v1.13 C2)
- Retry classification: `NonRetryableError` (`NON_RETRYABLE_ERROR`), `report_failure(..., retryable=True)`
  with `BUSINESS_FAILURE` retry/dead-letter chain and `explain_task` suggestion (v1.13 C3)

- Agent practice docs (`docs/agent-embedding.md` §15) and runnable examples
  `examples/37_streaming_results.py`, `38_budget_guard.py`, `39_retry_classification.py` (v1.13 C4)

## When this skill triggers

Invoke when the user is working with `neotask` code and needs help with:

- Adding `neotask` to their Python project
- Writing task scheduling/scheduling code
- Debugging task execution issues
- Choosing the right configuration for their use case
- Understanding neotask API patterns

## Skill structure

```
neotask/
├── SKILL.md          # Main skill definition (loaded by Claude Code)
├── README.md         # This file
├── references/       # Detailed API and configuration references
├── examples/         # Usage examples and patterns
├── scripts/          # Utility scripts
├── templates/        # Code templates
└── assets/           # Static assets
```
