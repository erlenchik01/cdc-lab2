# Notes — CDC Lab 2: Logical Clocks

Team: Tursumkan Yerlen (individual work, IT-2404)

**How to run my image:**

From the submitted fork, check out the submitted commit. The CI workflow uses its full SHA as the Docker tag.

```bash
git clone https://github.com/erlenchik01/cdc-lab2.git
cd cdc-lab2
docker pull ghcr.io/erlenchik01/cdc-lab2:$(git rev-parse HEAD)
./test.sh
```

**One design decision and why:**

Each peer has an independent FIFO outgoing queue and a background sender with retry. The node can accept a local write or message even when one peer is unreachable. A lock keeps the local clocks, log, versions, and queue insertion consistent. Duplicate chat and money packets are ignored. FIFO ordering also ensures that a snapshot marker cannot overtake a bank transfer on its channel. Chat uses a separate delivered-message count for causal ordering; the store uses vector clocks for each key to retain concurrent versions.

**One bug I had, how I found it, and a link to the commit that fixed it:**

The starter handler returned 404 for POST /say, as identified from the first chat test and the unimplemented handler. Part 1 added the endpoint and reliable delivery, including Lamport timestamps and duplicate protection.

Fix: https://github.com/erlenchik01/cdc-lab2/commit/0299ff8ba95f6591588671a60f09323a31c23b82

**Verification:** The 14 original test functions passed using a local three-node HTTP harness with simulated partitions. The official Docker-based suite and image publication are performed by GitHub Actions. AI assistance was used to implement, test and explain the lab.
