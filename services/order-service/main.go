package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"
    "net"
    "time"
    
    _ "github.com/lib/pq"
    "github.com/segmentio/kafka-go"
    "google.golang.org/grpc"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "github.com/sony/gobreaker"
    pb "shared/protos/order"
)

type orderServer struct {
    pb.UnimplementedOrderServiceServer
    db          *sql.DB
    kafkaWriter *kafka.Writer
    cb          *gobreaker.CircuitBreaker
}

type OrderService struct {
    db *sql.DB
}

func NewOrderService(db *sql.DB) *OrderService {
    return &OrderService{db: db}
}

func (s *OrderService) CreateOrder(ctx context.Context, req *pb.CreateOrderRequest) (*pb.CreateOrderResponse, error) {
    // Begin transaction
    tx, err := s.db.BeginTx(ctx, nil)
    if err != nil {
        return nil, status.Errorf(codes.Internal, "failed to begin transaction: %v", err)
    }
    defer tx.Rollback()
    
    // Calculate total amount
    var totalAmount float64
    for _, item := range req.Items {
        totalAmount += item.Price * float64(item.Quantity)
    }
    
    // Insert order
    var orderID string
    err = tx.QueryRowContext(ctx,
        "INSERT INTO orders (user_id, total_amount, status, shipping_address, payment_method) VALUES ($1, $2, $3, $4, $5) RETURNING id",
        req.UserId, totalAmount, "pending", req.ShippingAddress, req.PaymentMethod,
    ).Scan(&orderID)
    
    if err != nil {
        return nil, status.Errorf(codes.Internal, "failed to create order: %v", err)
    }
    
    // Insert order items
    for _, item := range req.Items {
        _, err = tx.ExecContext(ctx,
            "INSERT INTO order_items (order_id, product_id, quantity, price) VALUES ($1, $2, $3, $4)",
            orderID, item.ProductId, item.Quantity, item.Price,
        )
        if err != nil {
            return nil, status.Errorf(codes.Internal, "failed to create order items: %v", err)
        }
    }
    
    // Commit transaction
    if err = tx.Commit(); err != nil {
        return nil, status.Errorf(codes.Internal, "failed to commit transaction: %v", err)
    }
    
    // Publish event with retry
    go s.publishOrderCreatedEvent(orderID, req.UserId, totalAmount)
    
    return &pb.CreateOrderResponse{
        OrderId:     orderID,
        Status:      "pending",
        TotalAmount: totalAmount,
    }, nil
}

func (s *OrderService) publishOrderCreatedEvent(orderID, userID string, totalAmount float64) {
    // Event publishing with retry logic
    maxRetries := 3
    for i := 0; i < maxRetries; i++ {
        err := s.publishEvent(orderID, userID, totalAmount)
        if err == nil {
            return
        }
        log.Printf("Failed to publish event (attempt %d/%d): %v", i+1, maxRetries, err)
        time.Sleep(time.Duration(i+1) * time.Second)
    }
}

func (s *OrderService) publishEvent(orderID, userID string, totalAmount float64) error {
    // Implementation with circuit breaker
    _, err := s.cb.Execute(func() (interface{}, error) {
        // Publish to Kafka
        return nil, nil
    })
    return err
}

func initDB() (*sql.DB, error) {
    connStr := "host=postgres port=5432 user=postgres password=postgres dbname=orders sslmode=disable"
    db, err := sql.Open("postgres", connStr)
    if err != nil {
        return nil, err
    }
    
    // Create tables
    schema := `
    CREATE TABLE IF NOT EXISTS orders (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        user_id VARCHAR(255) NOT NULL,
        total_amount DECIMAL(10,2) NOT NULL,
        status VARCHAR(50) NOT NULL,
        shipping_address TEXT NOT NULL,
        payment_method VARCHAR(50) NOT NULL,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    
    CREATE TABLE IF NOT EXISTS order_items (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        order_id UUID REFERENCES orders(id),
        product_id VARCHAR(255) NOT NULL,
        quantity INT NOT NULL,
        price DECIMAL(10,2) NOT NULL
    );
    `
    
    _, err = db.Exec(schema)
    if err != nil {
        return nil, err
    }
    
    return db, nil
}

func main() {
    // Initialize database
    db, err := initDB()
    if err != nil {
        log.Fatal("Failed to connect to database:", err)
    }
    defer db.Close()
    
    // Initialize Kafka writer
    kafkaWriter := &kafka.Writer{
        Addr:     kafka.TCP("kafka:9092"),
        Topic:    "order-events",
        Balancer: &kafka.LeastBytes{},
    }
    defer kafkaWriter.Close()
    
    // Initialize circuit breaker
    cb := gobreaker.NewCircuitBreaker(gobreaker.Settings{
        Name:        "kafka-publisher",
        MaxRequests: 3,
        Interval:    10 * time.Second,
        Timeout:     30 * time.Second,
        ReadyToTrip: func(counts gobreaker.Counts) bool {
            failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
            return counts.Requests >= 3 && failureRatio >= 0.6
        },
    })
    
    // Create gRPC server
    grpcServer := grpc.NewServer(
        grpc.UnaryInterceptor(grpcInterceptor),
    )
    
    orderService := &OrderService{db: db}
    pb.RegisterOrderServiceServer(grpcServer, orderService)
    
    // Start server
    lis, err := net.Listen("tcp", ":50051")
    if err != nil {
        log.Fatal("Failed to listen:", err)
    }
    
    log.Println("Order service running on :50051")
    if err := grpcServer.Serve(lis); err != nil {
        log.Fatal("Failed to serve:", err)
    }
}

func grpcInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
    start := time.Now()
    
    // Log request
    log.Printf("Received request: %s", info.FullMethod)
    
    // Handle request
    resp, err := handler(ctx, req)
    
    // Log response time
    duration := time.Since(start)
    log.Printf("Request completed in %v", duration)
    
    return resp, err
}