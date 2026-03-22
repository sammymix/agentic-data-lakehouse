# Phase 8 — Grafana Monitoring Stack

> **Goal:** Full observability — Grafana dashboards for pipeline health, data quality trends, agent usage, and automated alerting.
> **Duration:** Week 10

---

## ✅ Checklist

- [ ] Prometheus scraping all FastAPI services
- [ ] Custom metrics: Kafka consumer lag, Spark job duration, dbt run results, GX pass/fail rate
- [ ] Grafana connected to Prometheus and PostgreSQL
- [ ] Dashboard 1: Pipeline Health (4 panels)
- [ ] Dashboard 2: Data Quality Over Time (3 panels)
- [ ] Dashboard 3: Agent Usage Analytics (4 panels)
- [ ] Alertmanager rules configured (Slack notifications)
- [ ] Dashboards exported as JSON and committed to repo

---

## 🤖 Claude Code Prompts — Phase 8

### Prompt P8-1 — Prometheus Metrics

```
Add Prometheus metrics instrumentation to all FastAPI services using prometheus-fastapi-instrumentator.

In src/agent/api.py and src/serving/query_api.py:
- Add prometheus-fastapi-instrumentator middleware (auto-instruments all endpoints)
- Add custom metrics:
  - agent_tool_calls_total: Counter, labels: tool_name, status (success/error)
  - agent_response_time_seconds: Histogram, labels: question_category
  - pipeline_kafka_lag: Gauge, labels: topic — updated by a background thread every 30s
  - data_quality_checks_total: Counter, labels: suite_name, result (pass/fail)
  - dbt_run_duration_seconds: Histogram, labels: models_run, status

Create src/monitoring/metrics_collector.py:
- Background service that runs every 60 seconds
- Collects: Kafka consumer lag per topic, MinIO bucket sizes, PostgreSQL table row counts
- Exposes a /metrics endpoint on port 9091 (separate from the API ports)
- Run as: python -m src.monitoring.metrics_collector
```

---

### Prompt P8-2 — Grafana Dashboards as Code

```
Create Grafana dashboard JSON files in src/monitoring/dashboards/.

Dashboard 1: pipeline_health.json
Panels:
- Kafka consumer lag (line chart, all topics, alert if >10000)
- MinIO storage used per bucket (bar chart)
- Last Spark job duration (stat panel)
- Last dbt run status (green/red stat panel)

Dashboard 2: data_quality.json
Panels:
- GX pass rate over time (line chart, 7 days)
- Failed expectations by suite (bar chart)
- Data freshness: hours since last gold table update (stat panel with red threshold at 25h)

Dashboard 3: agent_analytics.json
Panels:
- Questions asked per hour (bar chart)
- Most-used tools (horizontal bar chart)
- Agent response time p50/p95/p99 (line chart)
- Tool error rate by tool name (table)

Also create src/monitoring/provisioning/datasources.yml and src/monitoring/provisioning/dashboards.yml 
for Grafana auto-provisioning (so dashboards load automatically on container start).

Update docker-compose.yml to mount these provisioning files into the Grafana container.
```

---

### Prompt P8-3 — Alertmanager Rules

```
Create Prometheus alerting rules in src/monitoring/alert_rules.yml.

Define these alerts:

1. KafkaHighConsumerLag
   - Condition: kafka_consumer_lag > 10000 for 5 minutes
   - Severity: warning
   - Message: "Kafka consumer lag is {value} on topic {topic}"

2. DataQualityFailure  
   - Condition: data_quality_checks_total{result="fail"} increases
   - Severity: critical
   - Message: "GX suite {suite_name} has failures"

3. PipelineStale
   - Condition: time since last gold table update > 26 hours
   - Severity: warning
   - Message: "Gold tables have not been updated in 26+ hours"

4. AgentHighErrorRate
   - Condition: agent errors / total agent calls > 0.1 for 10 minutes
   - Severity: warning
   - Message: "Agent error rate is {value}%"

Configure Alertmanager to send all alerts to a Slack webhook.
Create src/monitoring/alertmanager.yml with the Slack routing config.
```

---

## 🔍 Verification

```bash
# Open Grafana at http://localhost:3000
# Login: admin/admin
# All 3 dashboards should be auto-loaded from provisioning

# Open Prometheus at http://localhost:9090
# Query: agent_tool_calls_total
# Should show data if you've asked the agent a few questions

# Trigger a test alert
# Temporarily stop the Kafka producer to create consumer lag
make kafka-producer-stop
# Wait 2 minutes — should get a Slack alert
```

---

## 📝 Commit Checkpoint

```bash
git add src/monitoring/
git commit -m "phase-8: Grafana monitoring — dashboards, Prometheus metrics, Alertmanager rules"
git push origin main
```

---

**← [Phase 7](./phase-7-chat-ui.md)** | **[Phase 9 →](./phase-9-production.md)**
