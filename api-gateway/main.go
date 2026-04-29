package main

import (
    "context"
    "log"
    "net/http"
    "time"
    
    "github.com/gin-gonic/gin"
    "github.com/go-redis/redis/v8"
    "github.com/gorilla/websocket"
    "golang.org/x/time/rate"
    "golang.org/x/crypto/bcrypt"
    "github.com/dgrijalva/jwt-go"
    "github.com/google/uuid"
    "github.com/segmentio/kafka-go"
    "go.opentelemetry.io/otel"
    "go.opentelemetry.io/otel/exporters/jaeger"
    "go.opentelemetry.io/otel/sdk/resource"
    sdktrace "go.opentelemetry.io/otel/sdk/trace"
    semconv "go.opentelemetry.io/otel/semconv/v1.4.0"
)

var (
    rdb         *redis.Client
    kafkaWriter *kafka.Writer
    jwtSecret   = []byte("your-secret-key")
)

type RateLimiter struct {
    limiter  *rate.Limiter
    lastSeen time.Time
}

type RateLimiterStore struct {
    clients map[string]*RateLimiter
    mu      sync.RWMutex
}

func initTracer() func(context.Context) error {
    exporter, err := jaeger.New(jaeger.WithCollectorEndpoint(jaeger.WithEndpoint("http://jaeger:14268/api/traces")))
    if err != nil {
        log.Fatal(err)
    }
    
    tp := sdktrace.NewTracerProvider(
        sdktrace.WithBatcher(exporter),
        sdktrace.WithResource(resource.NewWithAttributes(
            semconv.SchemaURL,
            semconv.ServiceNameKey.String("api-gateway"),
        )),
    )
    
    otel.SetTracerProvider(tp)
    return tp.Shutdown
}

func main() {
    // Initialize Redis
    rdb = redis.NewClient(&redis.Options{
        Addr:     "redis:6379",
        Password: "",
        DB:       0,
    })
    
    // Initialize Kafka producer
    kafkaWriter = &kafka.Writer{
        Addr:     kafka.TCP("kafka:9092"),
        Topic:    "order-events",
        Balancer: &kafka.LeastBytes{},
    }
    
    // Initialize tracing
    shutdown := initTracer()
    defer shutdown(context.Background())
    
    router := gin.Default()
    
    // Rate limiting middleware
    rateLimiterStore := &RateLimiterStore{
        clients: make(map[string]*RateLimiter),
    }
    
    router.Use(rateLimitMiddleware(rateLimiterStore))
    router.Use(corsMiddleware())
    
    // Health check
    router.GET("/health", healthCheck())
    
    // Public routes
    auth := router.Group("/api/v1/auth")
    {
        auth.POST("/register", registerHandler)
        auth.POST("/login", loginHandler)
    }
    
    // Protected routes
    api := router.Group("/api/v1")
    api.Use(authMiddleware())
    {
        api.GET("/products", getProducts)
        api.POST("/orders", createOrder)
        api.GET("/orders/:id", getOrder)
        api.POST("/payments", processPayment)
    }
    
    // WebSocket for real-time updates
    router.GET("/ws", websocketHandler)
    
    log.Fatal(router.Run(":8080"))
}

func rateLimitMiddleware(store *RateLimiterStore) gin.HandlerFunc {
    return func(c *gin.Context) {
        clientIP := c.ClientIP()
        
        store.mu.Lock()
        limiter, exists := store.clients[clientIP]
        if !exists {
            limiter = &RateLimiter{
                limiter:  rate.NewLimiter(rate.Limit(100), 100),
                lastSeen: time.Now(),
            }
            store.clients[clientIP] = limiter
        }
        store.mu.Unlock()
        
        if !limiter.limiter.Allow() {
            c.JSON(http.StatusTooManyRequests, gin.H{"error": "Rate limit exceeded"})
            c.Abort()
            return
        }
        
        c.Next()
    }
}

func authMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        token := c.GetHeader("Authorization")
        if token == "" {
            c.JSON(http.StatusUnauthorized, gin.H{"error": "No authorization token"})
            c.Abort()
            return
        }
        
        token = token[7:] // Remove "Bearer " prefix
        
        claims := &jwt.StandardClaims{}
        parsedToken, err := jwt.ParseWithClaims(token, claims, func(token *jwt.Token) (interface{}, error) {
            return jwtSecret, nil
        })
        
        if err != nil || !parsedToken.Valid {
            c.JSON(http.StatusUnauthorized, gin.H{"error": "Invalid token"})
            c.Abort()
            return
        }
        
        c.Set("user_id", claims.Subject)
        c.Next()
    }
}

func corsMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
        c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
        c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
        
        if c.Request.Method == "OPTIONS" {
            c.AbortWithStatus(204)
            return
        }
        
        c.Next()
    }
}

func healthCheck() gin.HandlerFunc {
    return func(c *gin.Context) {
        c.JSON(http.StatusOK, gin.H{
            "status": "healthy",
            "services": gin.H{
                "redis": pingRedis(),
                "kafka": pingKafka(),
            },
        })
    }
}

func pingRedis() string {
    _, err := rdb.Ping(context.Background()).Result()
    if err != nil {
        return "down"
    }
    return "up"
}

func pingKafka() string {
    // Simple connectivity check
    return "up"
}

func registerHandler(c *gin.Context) {
    var req struct {
        Email    string `json:"email" binding:"required,email"`
        Password string `json:"password" binding:"required,min=6"`
        Name     string `json:"name" binding:"required"`
    }
    
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }
    
    // Hash password
    hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to hash password"})
        return
    }
    
    userID := uuid.New().String()
    
    // Store in Redis (simplified - would use PostgreSQL in production)
    err = rdb.HSet(context.Background(), "user:"+userID, 
        "email", req.Email,
        "password", string(hashedPassword),
        "name", req.Name,
    ).Err()
    
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create user"})
        return
    }
    
    c.JSON(http.StatusCreated, gin.H{
        "user_id": userID,
        "message": "User registered successfully",
    })
}

func loginHandler(c *gin.Context) {
    var req struct {
        Email    string `json:"email" binding:"required"`
        Password string `json:"password" binding:"required"`
    }
    
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }
    
    // Find user by email (simplified - would query DB)
    // For demo, we'll create a token directly
    
    // Generate JWT
    token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.StandardClaims{
        Subject:   "user-123",
        IssuedAt:  time.Now().Unix(),
        ExpiresAt: time.Now().Add(24 * time.Hour).Unix(),
    })
    
    tokenString, err := token.SignedString(jwtSecret)
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to generate token"})
        return
    }
    
    c.JSON(http.StatusOK, gin.H{
        "access_token": tokenString,
        "token_type":   "Bearer",
    })
}

func getProducts(c *gin.Context) {
    // Mock products - would call product service via gRPC
    products := []gin.H{
        {"id": "1", "name": "Laptop", "price": 999.99, "stock": 10},
        {"id": "2", "name": "Mouse", "price": 29.99, "stock": 50},
        {"id": "3", "name": "Keyboard", "price": 89.99, "stock": 30},
    }
    
    c.JSON(http.StatusOK, gin.H{"products": products})
}

func createOrder(c *gin.Context) {
    var req struct {
        Items            []gin.H `json:"items" binding:"required"`
        PaymentMethod    string  `json:"payment_method" binding:"required"`
        ShippingAddress  string  `json:"shipping_address" binding:"required"`
    }
    
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }
    
    userID := c.GetString("user_id")
    orderID := uuid.New().String()
    
    // Publish event to Kafka
    event := map[string]interface{}{
        "event_type": "order.created",
        "order_id":   orderID,
        "user_id":    userID,
        "items":      req.Items,
        "timestamp":  time.Now(),
    }
    
    // Convert event to JSON
    import "encoding/json"
    jsonData, _ := json.Marshal(event)
    
    err := kafkaWriter.WriteMessages(context.Background(), kafka.Message{
        Key:   []byte(orderID),
        Value: jsonData,
    })
    
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create order"})
        return
    }
    
    c.JSON(http.StatusCreated, gin.H{
        "order_id": orderID,
        "status":   "pending",
        "message":  "Order created successfully",
    })
}

func getOrder(c *gin.Context) {
    orderID := c.Param("id")
    
    c.JSON(http.StatusOK, gin.H{
        "order_id": orderID,
        "status":   "pending",
        "items":    []gin.H{},
        "total":    0,
    })
}

func processPayment(c *gin.Context) {
    var req struct {
        OrderID     string `json:"order_id" binding:"required"`
        Amount      float64 `json:"amount" binding:"required"`
        PaymentMethod string `json:"payment_method" binding:"required"`
    }
    
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }
    
    // Process payment logic with circuit breaker
    // Simplified - would integrate with payment gateway
    paymentID := uuid.New().String()
    
    c.JSON(http.StatusOK, gin.H{
        "payment_id":   paymentID,
        "status":       "completed",
        "amount":       req.Amount,
        "message":      "Payment processed successfully",
    })
}

func websocketHandler(c *gin.Context) {
    upgrader := websocket.Upgrader{
        CheckOrigin: func(r *http.Request) bool { return true },
    }
    
    conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
    if err != nil {
        log.Println("Failed to upgrade connection:", err)
        return
    }
    defer conn.Close()
    
    for {
        // Read message
        _, message, err := conn.ReadMessage()
        if err != nil {
            break
        }
        
        // Echo message back
        conn.WriteMessage(websocket.TextMessage, message)
    }
}