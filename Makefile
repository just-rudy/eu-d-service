.SILENT:
.PHONY: build start producer init-subs clean-subs test-empty test-filled test-bad2 test-all up down down-v show-log

PG_URL ?= postgres://postgres:postgres@localhost:5432/events
D_SERVICE_PID_FILE := .d-service.pid
WORKERS ?= 4

# Запуск инфраструктуры

up:
	docker-compose up -d

# Остановка инфраструктуры

down:
	docker-compose down

# Остановка инфраструктуры и удаление volume

down-v:
	docker-compose down -v

# Сборка проекта

build:
	cd d-service && npm run build

# Остановить текущий d-service, если он запущен

stop:
	if [ -f "$(D_SERVICE_PID_FILE)" ]; then \
		if kill -0 "$$(cat $(D_SERVICE_PID_FILE))" 2>/dev/null; then \
			kill -9 "$$(cat $(D_SERVICE_PID_FILE))" 2>/dev/null || true; \
		fi; \
		rm -f "$(D_SERVICE_PID_FILE)"; \
	fi; \
	pid="$$(lsof -ti :3000 2>/dev/null || true)"; \
	if [ -n "$$pid" ]; then kill -9 $$pid 2>/dev/null || true; fi

# Запуск D-service

start: up
	$(MAKE) --no-print-directory stop
	cd d-service && node dist/d-service.js

start-http: up
	$(MAKE) --no-print-directory stop
	cd d-service && npm run start:ts -- --mode=http

start-worker: up
	$(MAKE) --no-print-directory stop
	cd d-service && npm run start:ts -- --mode=worker --workers=$(WORKERS)

# Показать последние строки лога d-service

show-log:
	tail -n 20 /tmp/rabbit-demo-d-service.log

# Запуск producer

producer:
	cd producer && node producer.js

# Инициализация тестовых подписок

init-subs: up
	cd d-service && node init-subs.js

# Очистка таблицы subscriptions

clean-subs:
	psql "$(PG_URL)" -c "DELETE FROM subscriptions;"

# Тест 1: пустая БД подписок

test-empty:
	printf "\n=== TEST: test-empty ===\n"
	$(MAKE) --no-print-directory stop
	$(MAKE) --no-print-directory clean-subs
	$(MAKE) --no-print-directory build
	$(MAKE) --no-print-directory start
	cd producer && node producer.js
	sleep 2
	printf "\n[INFO] d-service recent log:\n"
	$(MAKE) --no-print-directory show-log
	printf "[PASS] test-empty\n"
	$(MAKE) --no-print-directory stop

# Тест 2: заполненная БД подписок

test-filled:
	printf "\n=== TEST: test-filled ===\n"
	$(MAKE) --no-print-directory stop
	$(MAKE) --no-print-directory init-subs
	$(MAKE) --no-print-directory build
	$(MAKE) --no-print-directory start
	cd producer && node producer.js
	sleep 2
	printf "\n[INFO] d-service recent log:\n"
	$(MAKE) --no-print-directory show-log
	printf "[PASS] test-filled\n"
	$(MAKE) --no-print-directory stop

# Тест BAD2: недоступный URL

test-bad2:
	printf "\n=== TEST: test-bad2 ===\n"
	$(MAKE) --no-print-directory stop
	$(MAKE) --no-print-directory init-subs
	$(MAKE) --no-print-directory build
	$(MAKE) --no-print-directory start
	cd producer && node producer.js
	sleep 2
	printf "\n[INFO] d-service recent log:\n"
	$(MAKE) --no-print-directory show-log
	printf "[PASS] test-bad2\n"
	$(MAKE) --no-print-directory stop

# Запуск всех тестов по очереди

test-all:
	printf "\n=== RUNNING ALL TESTS ===\n"
	$(MAKE) --no-print-directory test-empty
	$(MAKE) --no-print-directory test-filled
	$(MAKE) --no-print-directory test-bad2
	printf "\n=== ALL TESTS COMPLETED ===\n"
