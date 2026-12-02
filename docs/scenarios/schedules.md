# Temporal Schedules

**Introduced:** Temporal Schedules reached GA in Nov 2023 and served as Temporal's flagship early-2024 recurring-execution push (replacing legacy Temporal Cron Workflows).

Open `/scenario/schedules`.

## What was harder

Recurring work previously relied on legacy Cron Workflows (`CronSchedule` on `StartWorkflowOptions`), external Kubernetes `CronJob`s, or bespoke database timer tables. Legacy cron workflows had awkward catch-up behavior, no built-in pause/unpause with notes, no ad-hoc manual trigger, and no first-class backfill for missed windows.

## What is simpler

A Temporal Schedule is a durable server-side resource with its own handle (`ScheduleClient().GetHandle(...)`). Operators and applications can create, describe, pause with a contextual note, unpause, trigger immediately, backfill a past time window, and delete schedules via typed SDK calls or the `temporal schedule` CLI — without mutating workflow code.

## Local demo

The demo wires a schedule to `ScheduledReportWorkflow`, defaulting to a 15-second interval so live runs appear quickly:

1. Enter a Schedule ID (`demo-report-schedule`), report label (`daily-ops-report`), and interval (`15s`, `30s`, or `1m`), then press **Create schedule**.
2. Watch the live status panel (polled every 3 seconds) show **ACTIVE** state, action count, next scheduled timestamps, and recent actions.
3. Press **Pause** and **Unpause** to toggle execution without deleting the schedule.
4. Press **Trigger now** to fire an immediate run using `SCHEDULE_OVERLAP_POLICY_ALLOW_ALL`.
5. Press **Backfill missed 3m** to replay the `[now - 3m, now]` window all at once. Inside `ScheduledReportWorkflow`, Temporal sets the `TemporalScheduledStartTime` search attribute to each missed slot's nominal timestamp; when `workflow.Now(ctx)` trails that nominal timestamp by more than two minutes, the workflow and UI mark the run as `backfilled`.

## Go SDK boundary

```go
// Client: create a schedule and control it through its handle.
_, err := c.ScheduleClient().Create(ctx, client.ScheduleOptions{
    ID: "demo-report-schedule",
    Spec: client.ScheduleSpec{
        Intervals: []client.ScheduleIntervalSpec{{Every: 15 * time.Second}},
    },
    Action: &client.ScheduleWorkflowAction{
        ID:        "demo-report-schedule-run",
        Workflow:  workshop.ScheduledReportWorkflow,
        Args:      []any{workshop.ScheduledReportInput{ScheduleID: "demo-report-schedule", Label: "daily-ops-report"}},
        TaskQueue: taskQueue,
    },
})

handle := c.ScheduleClient().GetHandle(ctx, "demo-report-schedule")
_ = handle.Backfill(ctx, client.ScheduleBackfillOptions{
    Backfill: []client.ScheduleBackfill{{
        Start:   time.Now().Add(-3 * time.Minute),
        End:     time.Now(),
        Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
    }},
})

// Workflow: distinguish live vs backfilled runs via TemporalScheduledStartTime.
key := temporal.NewSearchAttributeKeyTime("TemporalScheduledStartTime")
if scheduledAt, ok := workflow.GetTypedSearchAttributes(ctx).GetTime(key); ok {
    backfilled = workflow.Now(ctx).Sub(scheduledAt) > 2*time.Minute
}
```

## Verify without the UI

```bash
mise exec -- temporal schedule create \
  --schedule-id demo-report-schedule \
  --interval 15s \
  --task-queue workshop-main \
  --type ScheduledReportWorkflow \
  --input '{"scheduleId":"demo-report-schedule","label":"cli-check"}'

mise exec -- temporal schedule describe --schedule-id demo-report-schedule
mise exec -- temporal schedule pause --schedule-id demo-report-schedule --note "maintenance"
mise exec -- temporal schedule unpause --schedule-id demo-report-schedule --note "resumed"
mise exec -- temporal schedule trigger --schedule-id demo-report-schedule --overlap-policy AllowAll
mise exec -- temporal schedule backfill --schedule-id demo-report-schedule \
  --start-time "$(date -u -d '3 minutes ago' +%Y-%m-%dT%H:%M:%SZ)" \
  --end-time "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --overlap-policy AllowAll
mise exec -- temporal schedule delete --schedule-id demo-report-schedule
```
