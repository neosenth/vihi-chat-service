#!/bin/bash
# Start infrastructure
docker-compose up -d

# Wait for services
sleep 10

# Generate protobuf
./scripts/generate.sh

# Backend
cd backend
go mod tidy
go run cmd/server/main.go &

# Frontend (separate terminal)
cd ../frontend
flutter pub get
flutter run
