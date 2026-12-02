# Typed Search Attributes

**Introduced:** Go SDK v1.28.0, July 2024.

Open `/scenario/search-attributes`.

## What was harder

Setting and reading Search Attributes used untyped `map[string]any` payloads and raw string field names everywhere. Typos in attribute names, mismatched value types (`string` vs `int64`), and ad-hoc Visibility query strings failed only at runtime or silently missed records.

## What is simpler

`temporal.NewSearchAttributeKeyKeyword` and `temporal.NewSearchAttributeKeyInt64` define compile-time typed keys once and share them across:

- namespace registration (`EnsureSearchAttributes` using `key.GetName()` and `key.GetValueType()`),
- workflow start options (`TypedSearchAttributes: temporal.NewSearchAttributes(...)`),
- live workflow updates (`workflow.UpsertTypedSearchAttributes` and `workflow.GetTypedSearchAttributes`),
- Visibility query construction (`BuildSearchAttributeQuery`), and
- decoding `ListWorkflow` results (`DecodeSearchAttributes` + `.GetKeyword(...)` / `.GetInt64(...)`).

## Local demo

The demo registers three custom Search Attributes on the namespace:

| Typed key | Attribute name | Value type | Example values |
|---|---|---|---|
| `workshop.AttrTeam` | `WorkshopTeam` | `Keyword` | `payments`, `platform`, `ml` |
| `workshop.AttrEnv` | `WorkshopEnv` | `Keyword` | `prod`, `staging`, `dev` |
| `workshop.AttrPriority` | `WorkshopPriority` | `Int` (`int64`) | `1`–`100` |

1. **Start a tagged workflow** — starts `TaggedWorkWorkflow` with initial `TypedSearchAttributes` (`WorkshopTeam`, `WorkshopEnv`, `WorkshopPriority`).
2. **Typed Visibility filter** — builds a Visibility SQL query scoped to `WorkflowType = "TaggedWorkWorkflow"`, escaping keyword literals and formatting `>=` integer filters.
3. **Live upsert via Update** — clicking **Escalate to P90** on a `RUNNING` row sends the `Escalate` workflow update, which calls `workflow.UpsertTypedSearchAttributes(ctx, AttrPriority.ValueSet(90))` so Visibility updates immediately without restarting the workflow. Clicking **Finish** sends the `Finish` signal to complete it.

## Go SDK boundary

```go
// Shared typed keys:
var (
    AttrTeam     = temporal.NewSearchAttributeKeyKeyword("WorkshopTeam")
    AttrEnv      = temporal.NewSearchAttributeKeyKeyword("WorkshopEnv")
    AttrPriority = temporal.NewSearchAttributeKeyInt64("WorkshopPriority")
)

// Client: start with typed attributes.
run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
    ID:        wfID,
    TaskQueue: taskQueue,
    TypedSearchAttributes: temporal.NewSearchAttributes(
        AttrTeam.ValueSet("payments"),
        AttrEnv.ValueSet("prod"),
        AttrPriority.ValueSet(20),
    ),
}, TaggedWorkWorkflow, input)

// Workflow: read existing attributes and upsert live updates.
sa := workflow.GetTypedSearchAttributes(ctx)
err := workflow.UpsertTypedSearchAttributes(ctx, AttrPriority.ValueSet(90))
```

## Verify without the UI

List registered Search Attributes on the namespace and query matching executions directly with the Temporal CLI:

```bash
mise exec -- temporal operator search-attribute list --namespace default
mise exec -- temporal workflow list --query 'WorkflowType = "TaggedWorkWorkflow" AND WorkshopTeam = '\''payments'\'' AND WorkshopPriority >= 50'
```
