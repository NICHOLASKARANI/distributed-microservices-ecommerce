@echo off
echo Setting up Distributed Microservices E-commerce Platform...
echo.

REM Check if Docker is running
docker info > nul 2>&1
if errorlevel 1 (
    echo Docker is not running. Please start Docker Desktop first.
    exit /b 1
)

REM Start Docker Compose
echo Starting services with Docker Compose...
docker-compose -f docker-compose-local.yml up -d

echo.
echo Waiting for services to be ready...
timeout /t 10 /nobreak > nul

REM Initialize database
echo Initializing database schema...
docker exec -i distributed-microservices-ecommerce_postgres_1 psql -U postgres -d ecommerce < scripts/init.sql

echo.
echo Services are running!
echo.
echo API Gateway: http://localhost:8080
echo Jaeger UI: http://localhost:16686
echo Elasticsearch: http://localhost:9200
echo.
echo To stop services: docker-compose -f docker-compose-local.yml down
echo To view logs: docker-compose -f docker-compose-local.yml logs -f