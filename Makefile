include .env
export

OBS ?= true
APP_FILES = -f infra/docker-compose.yml
ALL_FILES = $(APP_FILES) -f infra/docker-compose.obs.yml
COMPOSE = docker compose $(if $(filter true,$(OBS)),$(ALL_FILES),$(APP_FILES)) --project-directory .
# Small heap of its own, because the broker's KAFKA_HEAP_OPTS would give this JVM 512m too
KAFKA_TOPICS = $(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka \
	/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092
# Every topic a service publishes to
TOPICS = order.created inventory.reserved inventory.rejected payment.completed
# Services with a Kafka consumer or producer, stopped while the topics are recreated
KAFKA_SERVICES = orders inventory payments billing

# Creates any missing topic with KAFKA_PARTITIONS and fails on an existing one with another count
define CREATE_TOPICS
	@for topic in $(TOPICS); do \
		$(KAFKA_TOPICS) --create --if-not-exists --topic $$topic \
			--partitions $(KAFKA_PARTITIONS) --replication-factor 1 || exit 1; \
		$(KAFKA_TOPICS) --describe --topic $$topic \
			| grep -q "PartitionCount: $(KAFKA_PARTITIONS)[[:space:]]" || { \
			echo "$$topic exists with a partition count other than KAFKA_PARTITIONS=$(KAFKA_PARTITIONS)," \
				"recreate it with make reset-topics"; \
			exit 1; }; \
	done
endef

# Defaults for make test, override with e.g. make test REQUESTS=200 LIMIT=50
REQUESTS ?= 100
LIMIT ?= 1000
ORDERS ?= 20
LINES ?= 3
# One configuration for make smoke, named as in its summary table, all of them when empty
ENTRY ?=
# make bench-*: one cell, <entry>-<rate> or a whole <entry>, all cells when empty; RERUN=1 runs
# again what results/runs.csv already has
CELL ?=
RERUN ?=
EXPERIMENT = python3 -m bench.experiments.$(1).run $(if $(CELL),--cell $(CELL)) $(if $(RERUN),--rerun)
ANALYSIS = python3 -m bench.experiments.$(1).analyze

.PHONY: up down obs seed reset reset-topics smoke health lint test test-invoices \
	bench-e1 bench-e2 bench-e3 bench-e4a bench-e4b bench-e4c bench-e5 bench-e6 \
	analyze-e1 analyze-e2 analyze-e3 analyze-e4a analyze-e4b analyze-e4c analyze-e5 analyze-e6 \
	report-e1 report-e2 report-e3 report-e4a report-e4b report-e4c report-e5 report-e6

# OBS=false leaves out infra/docker-compose.obs.yml and removes its containers if they are running.
# Services start last, so the schema and the topics already exist when their consumers start.
# An existing topic keeps its partition count, so a changed KAFKA_PARTITIONS fails here loudly
# until make reset-topics recreates it
up:
	$(COMPOSE) build
	$(COMPOSE) up -d --wait postgres kafka
	$(COMPOSE) run --rm --build migrate
	$(CREATE_TOPICS)
	$(COMPOSE) up -d --wait --remove-orphans

# Both files whatever OBS is, so monitoring containers and volumes go too
down:
	docker compose $(ALL_FILES) --project-directory . down -v

# make up with monitoring, whatever OBS is in .env
obs:
	$(MAKE) up OBS=true

# Replaces the whole catalogue, so it always ends with the same products. VACUUM ANALYZE because a
# freshly loaded table is slow to read until autovacuum reaches it, about a minute (TASK-37). Then
# writes the IDs seeded with no stock, which bench/scenarios use for orders that must fail
seed:
	$(COMPOSE) exec -T catalog python -m catalog.seed
	$(COMPOSE) exec -T postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "VACUUM ANALYZE products"
	@mkdir -p bench/results
	$(COMPOSE) exec -T postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -Atc \
		"SELECT coalesce(json_agg(id ORDER BY id), '[]') FROM products WHERE stock_quantity = 0" \
		> bench/results/zero_stock.json

# Partition counts cannot change in place, so every topic is deleted and created again with the
# current KAFKA_PARTITIONS. Events still on the topics are lost. Ends like make up, so the other
# .env changes that a failed make up left unapplied take effect too
reset-topics:
	$(COMPOSE) stop $(KAFKA_SERVICES)
	@for topic in $(TOPICS); do $(KAFKA_TOPICS) --delete --if-exists --topic $$topic || exit 1; done
	@while $(KAFKA_TOPICS) --list | grep -qxF $(addprefix -e ,$(TOPICS)); do sleep 1; done
	$(CREATE_TOPICS)
	$(COMPOSE) up -d --wait --remove-orphans

# Before every measured run, after make up: topics with the current KAFKA_PARTITIONS, stock
# reseeded, and reservations emptied so they add up to stock_reserved again
reset: reset-topics seed
	$(COMPOSE) exec -T postgres psql -U $(POSTGRES_USER) -d $(POSTGRES_DB) -c "TRUNCATE reservations"

# Boots every configuration in bench/matrix.yaml in turn and runs orders through it. Rewrites .env
# while it runs and restores it, and leaves the stack down, volumes included
smoke:
	python3 -m bench.smoke $(ENTRY)

# Every run of one experiment in bench/experiments/<name>, each from empty volumes: hours. Skips
# the runs results/runs.csv already has, so a stopped one resumes. Leaves the stack down
bench-e1:
	$(call EXPERIMENT,e1_async)
bench-e2:
	$(call EXPERIMENT,e2_cache)
bench-e3:
	$(call EXPERIMENT,e3_transport)
bench-e4a:
	$(call EXPERIMENT,e4a_resilience)
bench-e4b:
	$(call EXPERIMENT,e4b_consumers)
bench-e4c:
	$(call EXPERIMENT,e4c_workers)
bench-e5:
	$(call EXPERIMENT,e5_event_loop)
bench-e6:
	$(call EXPERIMENT,e6_profiling)

# Charts and tables into thesis/figures and thesis/tables, the report into the experiment's
# results/report.md, all from its results/runs.csv. The same CSV gives the same files
analyze-e1:
	$(call ANALYSIS,e1_async)
analyze-e2:
	$(call ANALYSIS,e2_cache)
analyze-e3:
	$(call ANALYSIS,e3_transport)
analyze-e4a:
	$(call ANALYSIS,e4a_resilience)
analyze-e4b:
	$(call ANALYSIS,e4b_consumers)
analyze-e4c:
	$(call ANALYSIS,e4c_workers)
analyze-e5:
	$(call ANALYSIS,e5_event_loop)
analyze-e6:
	$(call ANALYSIS,e6_profiling)

# The runs, then the analysis, also when some runs failed: the report warns about them
report-e1:
	-$(call EXPERIMENT,e1_async)
	$(call ANALYSIS,e1_async)
report-e2:
	-$(call EXPERIMENT,e2_cache)
	$(call ANALYSIS,e2_cache)
report-e3:
	-$(call EXPERIMENT,e3_transport)
	$(call ANALYSIS,e3_transport)
report-e4a:
	-$(call EXPERIMENT,e4a_resilience)
	$(call ANALYSIS,e4a_resilience)
report-e4b:
	-$(call EXPERIMENT,e4b_consumers)
	$(call ANALYSIS,e4b_consumers)
report-e4c:
	-$(call EXPERIMENT,e4c_workers)
	$(call ANALYSIS,e4c_workers)
report-e5:
	-$(call EXPERIMENT,e5_event_loop)
	$(call ANALYSIS,e5_event_loop)
report-e6:
	-$(call EXPERIMENT,e6_profiling)
	$(call ANALYSIS,e6_profiling)

health:
	@curl -fsS localhost:$(CATALOG_PORT)/health && echo
	@curl -sS localhost:$(CATALOG_PORT)/ready && echo
	@curl -fsS localhost:$(ORDERS_PORT)/health && echo
	@curl -sS localhost:$(ORDERS_PORT)/ready && echo
	@port=$$($(COMPOSE) port inventory 8000 | sed 's/.*://'); \
		curl -fsS localhost:$$port/health && echo && curl -sS localhost:$$port/ready && echo
	@port=$$($(COMPOSE) port payments 8000 | sed 's/.*://'); \
		curl -fsS localhost:$$port/health && echo && curl -sS localhost:$$port/ready && echo
	@curl -fsS localhost:$(BILLING_PORT)/health && echo
	@curl -sS localhost:$(BILLING_PORT)/ready && echo

# REQUESTS parallel requests to GET /catalog/products?limit=LIMIT, with server and client times
test:
	python3 bench/parallel_products.py --requests $(REQUESTS) --limit $(LIMIT)

# ORDERS parallel orders of LINES lines to POST /orders, timed until billing-worker has generated
# every invoice. Uses up one unit of stock per line, make seed restores it
test-invoices:
	python3 bench/parallel_invoices.py --orders $(ORDERS) --lines $(LINES)
