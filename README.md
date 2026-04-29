# Distributed Microservices E-commerce Platform

A production-ready, cloud-native e-commerce platform built with Go microservices, event-driven architecture, and Kubernetes.

## 🚀 Features

- **Microservices Architecture**: Auth, Product, Order, Payment, Inventory, Shipping
- **Event-Driven**: Kafka-based event streaming for async communication
- **API Gateway**: Rate limiting, circuit breakers, JWT auth, WebSocket support
- **Observability**: Distributed tracing with Jaeger, metrics, health checks
- **High Availability**: Horizontal scaling, resilience patterns, retry logic
- **Database**: PostgreSQL for writes, Redis for caching, Elasticsearch for search

## 🛠 Tech Stack

- **Language**: Go 1.21+
- **Framework**: Gin, gRPC
- **Databases**: PostgreSQL, Redis, Elasticsearch
- **Message Broker**: Apache Kafka
- **Container**: Docker, Kubernetes
- **Monitoring**: Jaeger, Prometheus (optional)
- **CI/CD**: GitLab CI/CD with auto-scaling

## 📦 Quick Start

### Prerequisites
- Docker & Docker Compose
- Go 1.21+
- Make

### Run Locally
```bash
# Clone and setup
git clone https://github.com/NICHOLASKARANI/distributed-microservices-ecommerce
cd distributed-microservices-ecommerce

# Start all services
make run-local

# Run tests
make test

# Load testing
make load-test