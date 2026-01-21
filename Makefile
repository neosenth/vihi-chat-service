.PHONY: all dev infra generate backend frontend clean test

all: infra generate backend frontend

infra:
	docker-compose up -d
	@echo "✅ Infrastructure running (TimescaleDB:5432, MinIO:9000, Redis:6379)"

generate:
	buf generate
	@echo "✅ Protobuf code generated"

backend:
	cd backend && go mod tidy && go run cmd/server/main.go

frontend:
	cd frontend && flutter pub get && flutter run

dev:
	docker-compose up -d & \
	make generate & \
	(cd backend && go run cmd/server/main.go) & \
	sleep 5 && \
	cd frontend && flutter run

clean:
	docker-compose down -v
	rm -rf backend/gen frontend/gen
	rm -rf frontend/build
	flutter clean

test:
	cd backend && go test ./...
	cd frontend && flutter test
