# GoFrame Template For SingleRepo

Quick Start: 
- https://goframe.org/quick

## Websocket + Kafka bridge

- Websocket endpoint: `GET /ws` (upgrades). Payloads are text frames containing raw Kafka message values.
- Kafka consumer: configured via config (see `config.yaml` example in kustomize overlay). Default topic `ws-topic`, group `ws-consumer`.

### Local run

1) Start Kafka locally and create the topic (e.g. `ws-topic`).
2) Configure `manifest/deploy/kustomize/overlays/develop/configmap.yaml` with your brokers/topic/group/auth.
3) Run server: `go run ./main.go`
4) Connect a websocket client to `ws://localhost:8000/ws`.
5) Produce a Kafka message to the configured topic; the message value is pushed to all connected websocket clients.

### Config keys

```yaml
websocket:
  path: "/ws"

kafka:
  brokers: ["localhost:9092"]
  topic: "ws-topic"
  groupID: "ws-consumer"
  startOldest: true
  tls: false
  sasl:
    enable: false
    mechanism: "PLAIN"
    username: ""
    password: ""
```

Notes:
- Set `startOldest: true` to consume from earliest on first run.
- Enable SASL/TLS as needed for your cluster.
