# Notes

Team: Islam Ardak, Yeva Utemissova

**How to run my image:** the tag is the full SHA of the last commit on `main`.

```bash
export IMAGE=ghcr.io/ghoulvon/cdc-lab2:$(git rev-parse HEAD)
docker compose up -d
curl -X POST localhost:8001/say -d '{"text": "hi"}'     # node-a
curl localhost:8002/log                                 # node-b
docker compose down
```

**One design decision and why:** All traffic between nodes (chat, store versions, money, snapshot markers) uses one
FIFO channel per peer. Items are numbered 1, 2, 3... One thread per peer sends the unacknowledged items again until the
peer answers with the last number it accepted. The receiver accepts only the next number, so a repeated request changes
nothing. This solves three problems in one place: messages survive a partition, they arrive exactly once, and the order
is kept, which the Chandy-Lamport snapshot requires. The price is that one slow item delays everything behind it, and
that a restarted node cannot rejoin, because the numbers are only in memory.

**One bug I had, how I found it, and a link to the commit that fixed it:** The nodes ignored the stop signal. All tests
passed, because they stop the containers with `-t 0`. It showed up when running the commands above by hand: stopping took
10.4 s, and `docker compose ps -a` showed `Exited (137)`, so Docker had killed the nodes after its 10 s timeout. The
reason: Python is process 1 in the container, and Linux ignores SIGTERM for process 1 unless the program handles it.
With a SIGTERM handler, stopping takes 0.4 s and the exit code is 0.
Fix: https://github.com/ghoulvon/cdc-lab2/commit/57cfff18fb36bd7472a2a7866654957549169403
