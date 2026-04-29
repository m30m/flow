.PHONY: infra pipeline observability grafana all down down-all ps lint test check-alerts test-alerts

# ── Infrastructure only (Redis + MinIO + Postgres) ──────────────────────
infra:
	docker compose up -d --wait

# ── Pipeline processes ──────────────────────────────────────────────────
pipeline:
	docker compose --profile pipeline up -d --build

# ── Observability ───────────────────────────────────────────────────────
observability:
	docker compose --profile observability up -d

# ── Grafana (optional dashboards) ───────────────────────────────────────
grafana:
	docker compose --profile grafana up -d

# ── Everything ──────────────────────────────────────────────────────────
all:
	docker compose --profile pipeline --profile observability up -d --build

# ── Tear down ───────────────────────────────────────────────────────────
down:
	docker compose --profile '*' down

down-all:
	docker compose --profile '*' down -v

# ── Status ──────────────────────────────────────────────────────────────
ps:
	docker compose --profile '*' ps

# ── Python checks ───────────────────────────────────────────────────────
lint:
	uv run ruff check deeterflow/ tests/

fmt:
	uv run ruff format deeterflow/ tests/

test:
	uv run pytest tests/ -v

# ── Prometheus rules validation ─────────────────────────────────────────
check-alerts:
	promtool check rules ops/prometheus/rules/deeterflow-alerts.yml

test-alerts:
	promtool test rules ops/prometheus/tests/deeterflow-alerts.test.yml

# ── Quick smoke test ────────────────────────────────────────────────────
smoke:
	@echo "Redis ping:"
	@redis-cli -h localhost ping 2>/dev/null || echo "  (not running)"
	@echo "MinIO health:"
	@curl -sf http://localhost:9000/minio/health/live && echo "  OK" || echo "  (not running)"
	@echo "Postgres:"
	@docker compose exec -T postgres pg_isready -U deeterflow 2>/dev/null || echo "  (not running)"
	@echo "Prometheus targets:"
	@curl -sf http://localhost:9090/api/v1/targets 2>/dev/null | python3 -m json.tool 2>/dev/null || echo "  (not running)"