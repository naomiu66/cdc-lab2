# Notes

Team: Vladimir Artemyev, Konstantin Koshevoy

## How to run my image:

First, download the Docker image from GitHub Container Registry:

```bash
docker pull ghcr.io/naomiu66/cdc-lab2:40c0f70385cb565608b1100eba608a1caaa25810
```

Create a Docker network so that the three nodes can communicate with each other:

```bash
docker network create lab-net
```

Run the three containers:

```bash
docker run -d --name node-a --network lab-net -p 8001:8000 -e NODE_ID=node-a -e PEERS=node-b:8000,node-c:8000 ghcr.io/naomiu66/cdc-lab2:40c0f70385cb565608b1100eba608a1caaa25810

docker run -d --name node-b --network lab-net -p 8002:8000 -e NODE_ID=node-b -e PEERS=node-a:8000,node-c:8000 ghcr.io/naomiu66/cdc-lab2:40c0f70385cb565608b1100eba608a1caaa25810

docker run -d --name node-c --network lab-net -p 8003:8000 -e NODE_ID=node-c -e PEERS=node-a:8000,node-b:8000 ghcr.io/naomiu66/cdc-lab2:40c0f70385cb565608b1100eba608a1caaa25810
```

Check that the nodes are running:

```bash
curl http://localhost:8001/health
curl http://localhost:8002/health
curl http://localhost:8003/health
```

Each node listens on port 8000 inside its container. The environment variables `NODE_ID` and `PEERS` identify the node and its communication partners.

## One design decision and why:

One important design decision was to use a separate message queue and background worker thread for each peer.

Each node sends outgoing messages through its own queue. The worker retries delivery when a peer is temporarily unavailable, using a timeout between attempts.

This approach prevents an unreachable node from blocking communication with other nodes. It also allows the HTTP API to respond to clients immediately while messages are delivered in the background.

Another important decision was to use vector clocks and message dependency tracking (`seen`) to preserve causal ordering. Messages that depend on missing messages are temporarily stored in a waiting queue and displayed only when their dependencies have arrived.

For replicated storage, vector clocks are used to detect concurrent writes. Instead of deleting conflicting versions, the system keeps both versions until a later write resolves the conflict.
