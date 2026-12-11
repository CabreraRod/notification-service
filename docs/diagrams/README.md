# Diagrams

| File | Shows | Used in |
|---|---|---|
| `architecture.png` | Services, Kafka topics and where each failure goes | [README](../../README.md#architecture) |
| `sequence-retry.png` | One webhook that fails once (`500`) and is delivered on the retry | [README](../../README.md#one-notification-step-by-step) |
| `status-lifecycle.png` | The `status` values and what moves a notification between them | [README](../../README.md#status-lifecycle), [API reference](../api.md#get-v1notificationsid) |
| `notifyctl.png` | Each `notifyctl` command and menu section, and the service it calls | [README](../../README.md#try-it-with-notifyctl-step-by-step), [API reference](../api.md#notifyctl) |

They are drawn in Whimsical and exported as PNG, on a white background so they
read the same in GitHub's light and dark themes. The names in them (statuses,
topics, ports, retry delays, which errors are retried) come from the code:
`migrations/`, `internal/kafka/topics.go`, `internal/retry`,
`internal/delivery/*/sender.go` and `docker-compose.yml`. When one of those
changes, update the board, export the diagram again and replace the file here.
