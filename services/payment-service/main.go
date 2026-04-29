package main

import (
    "context"
    "encoding/json"
    "log"
    "sync"
    "time"
    
    "github.com/go-redis/redis/v8"
    "github.com/segmentio/kafka-go"
    "github.com/sony/gobreaker"
    "golang.org/x/sync/errgroup"
)

type PaymentProcessor struct {
    redisClient *redis.Client
    kafkaReader *kafka.Reader
    kafkaWriter *kafka.Writer
    cb          *gobreaker.CircuitBreaker
    mu          sync.RWMutex
    payments    map[string]*Payment
}

type Payment struct {
    ID            string    `json:"id"`
    OrderID       string    `json:"order_id"`
    Amount        float64   `json:"amount"`
    Status        string    `json:"status"`
    PaymentMethod string    `json:"payment_method"`
    CreatedAt     time.Time `json:"created_at"`
}

func NewPaymentProcessor() *PaymentProcessor {
    processor := &PaymentProcessor{
        redisClient: redis.NewClient(&redis.Options{
            Addr: "redis:6379",
        }),
        payments: make(map[string]*Payment),
    }
    
    // Initialize circuit breaker for payment gateway
    processor.cb = gobreaker.NewCircuitBreaker(gobreaker.Settings{
        Name:        "payment-gateway",
        MaxRequests: 5,
        Interval:    30 * time.Second,
        Timeout:     60 * time.Second,
        OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
            log.Printf("Circuit breaker '%s' changed from %v to %v", name, from, to)
        },
    })
    
    return processor
}

func (p *PaymentProcessor) Start() {
    // Setup Kafka consumer
    p.kafkaReader = kafka.NewReader(kafka.ReaderConfig{
        Brokers:   []string{"kafka:9092"},
        Topic:     "order-events",
        GroupID:   "payment-service",
        MinBytes:  10e3,
        MaxBytes:  10e6,
    })
    
    // Setup Kafka producer
    p.kafkaWriter = &kafka.Writer{
        Addr:     kafka.TCP("kafka:9092"),
        Topic:    "payment-events",
        Balancer: &kafka.LeastBytes{},
    }
    
    // Start processing messages with worker pool
    workerCount := 5
    g, ctx := errgroup.WithContext(context.Background())
    
    for i := 0; i < workerCount; i++ {
        g.Go(func() error {
            return p.processMessages(ctx)
        })
    }
    
    // Health check goroutine
    g.Go(func() error {
        ticker := time.NewTicker(30 * time.Second)
        defer ticker.Stop()
        
        for {
            select {
            case <-ctx.Done():
                return nil
            case <-ticker.C:
                p.healthCheck()
            }
        }
    })
    
    if err := g.Wait(); err != nil {
        log.Fatal("Error in payment service:", err)
    }
}

func (p *PaymentProcessor) processMessages(ctx context.Context) error {
    for {
        select {
        case <-ctx.Done():
            return nil
        default:
            msg, err := p.kafkaReader.ReadMessage(ctx)
            if err != nil {
                log.Printf("Error reading message: %v", err)
                continue
            }
            
            var event map[string]interface{}
            if err := json.Unmarshal(msg.Value, &event); err != nil {
                log.Printf("Error unmarshaling event: %v", err)
                continue
            }
            
            eventType, ok := event["event_type"].(string)
            if !ok {
                continue
            }
            
            switch eventType {
            case "order.created":
                p.handleOrderCreated(event)
            case "payment.processed":
                p.handlePaymentProcessed(event)
            }
        }
    }
}

func (p *PaymentProcessor) handleOrderCreated(event map[string]interface{}) {
    orderID, _ := event["order_id"].(string)
    userID, _ := event["user_id"].(string)
    items, _ := event["items"].([]interface{})
    
    // Calculate total amount
    var totalAmount float64
    for _, item := range items {
        itemMap := item.(map[string]interface{})
        if price, ok := itemMap["price"].(float64); ok {
            if quantity, ok := itemMap["quantity"].(float64); ok {
                totalAmount += price * quantity
            }
        }
    }
    
    // Process payment with circuit breaker and retry
    payment, err := p.processPaymentWithRetry(orderID, totalAmount)
    if err != nil {
        log.Printf("Failed to process payment for order %s: %v", orderID, err)
        p.publishPaymentFailedEvent(orderID, err.Error())
        return
    }
    
    // Store payment
    p.mu.Lock()
    p.payments[payment.ID] = payment
    p.mu.Unlock()
    
    // Cache in Redis
    p.cachePayment(payment)
    
    // Publish payment processed event
    p.publishPaymentProcessedEvent(payment)
}

func (p *PaymentProcessor) processPaymentWithRetry(orderID string, amount float64) (*Payment, error) {
    maxRetries := 3
    
    for i := 0; i < maxRetries; i++ {
        payment, err := p.processPayment(orderID, amount)
        if err == nil {
            return payment, nil
        }
        
        log.Printf("Payment attempt %d failed for order %s: %v", i+1, orderID, err)
        
        // Exponential backoff
        backoff := time.Duration(1<<uint(i)) * time.Second
        time.Sleep(backoff)
    }
    
    return nil, fmt.Errorf("failed to process payment after %d attempts", maxRetries)
}

func (p *PaymentProcessor) processPayment(orderID string, amount float64) (*Payment, error) {
    // Use circuit breaker for external payment gateway call
    result, err := p.cb.Execute(func() (interface{}, error) {
        // Simulate external payment gateway API call
        // In production, this would call Stripe, PayPal, etc.
        
        // Simulate network issues
        if time.Now().Unix()%3 == 0 { // 33% failure rate for demo
            return nil, fmt.Errorf("payment gateway temporarily unavailable")
        }
        
        payment := &Payment{
            ID:            generatePaymentID(),
            OrderID:       orderID,
            Amount:        amount,
            Status:        "completed",
            PaymentMethod: "credit_card",
            CreatedAt:     time.Now(),
        }
        
        // Simulate processing delay
        time.Sleep(100 * time.Millisecond)
        
        return payment, nil
    })
    
    if err != nil {
        return nil, err
    }
    
    return result.(*Payment), nil
}

func (p *PaymentProcessor) cachePayment(payment *Payment) {
    data, _ := json.Marshal(payment)
    p.redisClient.Set(context.Background(), 
        "payment:"+payment.ID, 
        data, 
        24*time.Hour,
    )
}

func (p *PaymentProcessor) publishPaymentProcessedEvent(payment *Payment) {
    event := map[string]interface{}{
        "event_type":   "payment.processed",
        "payment_id":   payment.ID,
        "order_id":     payment.OrderID,
        "amount":       payment.Amount,
        "status":       payment.Status,
        "timestamp":    time.Now(),
    }
    
    data, _ := json.Marshal(event)
    err := p.kafkaWriter.WriteMessages(context.Background(), kafka.Message{
        Key:   []byte(payment.OrderID),
        Value: data,
    })
    
    if err != nil {
        log.Printf("Failed to publish payment processed event: %v", err)
    }
}

func (p *PaymentProcessor) publishPaymentFailedEvent(orderID, reason string) {
    event := map[string]interface{}{
        "event_type": "payment.failed",
        "order_id":   orderID,
        "reason":     reason,
        "timestamp":  time.Now(),
    }
    
    data, _ := json.Marshal(event)
    p.kafkaWriter.WriteMessages(context.Background(), kafka.Message{
        Key:   []byte(orderID),
        Value: data,
    })
}

func (p *PaymentProcessor) healthCheck() {
    p.mu.RLock()
    paymentCount := len(p.payments)
    p.mu.RUnlock()
    
    log.Printf("Health check: %d active payments, Circuit breaker state: %v", 
        paymentCount, p.cb.State())
}

func generatePaymentID() string {
    return fmt.Sprintf("pay_%d", time.Now().UnixNano())
}

func main() {
    processor := NewPaymentProcessor()
    log.Println("Starting payment service...")
    processor.Start()
}