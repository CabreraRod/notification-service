# Terminal demo recorded with VHS (https://github.com/charmbracelet/vhs) against
# the running stack. How to re-record: docs/demo/README.md.
Output "out/demo.gif"
Output "out/demo.mp4"

Set Shell bash
Set FontSize 15
Set Width 1280
Set Height 760
Set Padding 16
Set TypingSpeed 35ms
Set Theme "Dracula"

Hide
Type "source /demo/helpers.sh && curl -s -X POST $RECEIVER/reset && set +m && export PS1='$ ' && clear"
Enter
Show

Type "# 1. Submit a webhook notification: 202 Accepted"
Enter
Type "notify order-42 ok"
Enter
Sleep 2s
Type "# Retry the same request: same id, 200 + Idempotent-Replayed"
Enter
Type "notify order-42 ok"
Enter
Sleep 2s
Type "# Same key, different body: rejected"
Enter
Type "notify order-42 400"
Enter
Sleep 2s
Type "status   # delivered, one attempt"
Enter
Wait+Screen@10s /1: success 200/
Sleep 2s

Type "clear"
Enter
Type "# 2. The receiver fails once (HTTP 500): retried through the 10s tier"
Enter
Type "notify flaky-7 'fail_first&n=1' && follow"
Enter
Wait+Screen@40s /2: success 200/
Sleep 2s

Type "# 3. Permanent failure (HTTP 400): dead after one attempt, sent to the DLQ"
Enter
Type "notify broken-9 400 && follow"
Enter
Wait+Screen@20s /permanent_error/
Sleep 3s

Type "clear"
Enter
Type "# 4. Crash the worker (SIGKILL), then keep sending: the API still accepts"
Enter
Type "docker kill notificationservice-worker-1 && burst 300"
Enter
Sleep 6s
Type "# Nothing is delivered while it is down. Restart it in 10s and watch the backlog"
Enter
Type "(sleep 10; docker start notificationservice-worker-1 >/dev/null; echo '  >>> worker restarted') & settle"
Enter
Wait+Screen@120s /0 lost/
Sleep 3s
Type "stats   # what the receiver acknowledged"
Enter
Sleep 3s

Type "# 5. Email goes to the Mailpit inbox"
Enter
Type "email welcome-1"
Enter
Sleep 4s
