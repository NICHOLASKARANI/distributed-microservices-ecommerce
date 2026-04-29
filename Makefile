.PHONY: build push deploy test clean

build:
	@echo "Building services..."
	docker-compose build

push:
	@echo "Pushing to registry..."
	docker-compose push

deploy:
	@echo "Deploying to Kubernetes..."
	kubectl apply -f k8s/namespace.yaml
	kubectl apply -f k8s/
	kubectl rollout status deployment -n ecommerce

test:
	@echo "Running tests..."
	go test -v -race -cover ./...

run-local:
	@echo "Starting local environment..."
	docker-compose up -d
	@echo "Waiting for services to be ready..."
	sleep 10
	@echo "Services are running!"
	@echo "API Gateway: http://localhost:8080"
	@echo "Jaeger UI: http://localhost:16686"

stop-local:
	docker-compose down -v

clean:
	docker-compose down -v
	docker system prune -f

load-test:
	@echo "Running load tests..."
	hey -z 30s -c 100 -m POST -H "Content-Type: application/json" \
		-d '{"email":"test@test.com","password":"test123"}' \
		http://localhost:8080/api/v1/auth/login

monitor:
	@echo "Opening monitoring dashboards..."
	open http://localhost:8080/health
	open http://localhost:16686
	open http://localhost:9200

.PHONY: proto
proto:
	@echo "Generating protobuf files..."
	protoc --go_out=. --go-grpc_out=. shared/protos/*.proto

.PHONY: seed
seed:
	@echo "Seeding database..."
	go run scripts/seed.go