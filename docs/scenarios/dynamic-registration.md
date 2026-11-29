# Dynamic Workflows and Activities

**Introduced:** Go SDK v1.35.0, July 2025.

Open `/scenario/dynamic`.

## What was harder

Generic routing and fallback handlers required custom reflection or a name-to-function switch maintained by the application.

## What is simpler

The worker registers a dynamic workflow and activity implementation once, and handlers receive the requested name and encoded arguments.

## Why it matters

Without this, every routable name needs a concrete registration and a name-to-function
switch that someone has to maintain. With one dynamic handler, names discovered at
runtime still work: a string can be passed straight to `ExecuteWorkflow` /
`ExecuteActivity` and the worker will route it.

## Local demo

Every operation below starts a workflow whose type name is registered **nowhere**.
The worker hands it to `DynamicWorkflow`. Three of the operations then call an activity
whose name is *also* unregistered, so that call falls through to `DynamicActivity`.

| Operation | Calls an unregistered activity | Result |
|---|---|---|
| `reverse-quote` | `dyn-reverse` | quote reversed |
| `shout-quote` | `dyn-upper` | uppercase |
| `echo` | `dyn-echo` | passthrough |
| `count-quote` | — | `n words, m characters` |
| `checksum-quote` | — | FNV-64 hex |
| `author-initials` | — | e.g. `E.L.T.` |

Any other name also works — `DynamicWorkflow` echoes it. That is the point of the
handler: it is the fallback for names nobody registered.

The response reports the routing decision rather than asserting it:

- `requestedWorkflowType` — the string that was passed to `ExecuteWorkflow`
- `handledBy` — `dynamic`, or `static` if you ticked the registered-workflow checkbox
- `workflowTypeSeenByWorker` — `workflow.GetInfo(ctx).WorkflowType.Name` inside the handler
- `activity.requestedName` / `handledBy` — the same for the activity call
- `historyActivityNames` — read back from Event History, so it is the server's view

## Go SDK boundary

```go
// Client: the name is a plain string, so nothing has to be registered for it.
run, err := c.ExecuteWorkflow(ctx, options, "reverse-quote", call)

// Worker: one implementation handles every unknown workflow name.
func DynamicWorkflow(ctx workflow.Context, args converter.EncodedValues) (DynamicResult, error) {
    name := workflow.GetInfo(ctx).WorkflowType.Name
    // ...decode args, then route on name
    err := workflow.ExecuteActivity(ctx, "dyn-reverse", text).Get(ctx, &result)
}
```

Both handlers take a single `converter.EncodedValues` argument, which is required for
dynamic registration. Only one dynamic workflow and one dynamic activity may exist per
worker.

## Verify without the UI

```bash
mise exec -- temporal workflow list --query 'WorkflowType="echo"'
mise exec -- temporal workflow show --workflow-id <id-from-the-page>
```

The history names the workflow type as the string you asked for, and an
`ActivityTaskScheduled` event names `dyn-echo` — even though no such activity is
registered anywhere in the worker.

## Caveat

A concrete registration always wins. If you ever register `reverse-quote` for real, the
dynamic handler stops being used for it and the demo silently stops demonstrating
anything. `dynamic_test.go` asserts all six operations resolve to `dynamic` for exactly
that reason.
