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

**One bug I had, how I found it, and a link to the commit that fixed it:** TODO
