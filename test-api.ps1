# PowerShell script to test the API
$baseUrl = "http://localhost:8080"

Write-Host "Testing API Gateway..." -ForegroundColor Green

# Test health endpoint
Write-Host "`n1. Testing health endpoint..."
$response = Invoke-WebRequest -Uri "$baseUrl/health" -Method Get
Write-Host "Health Check: $($response.Content)" -ForegroundColor Yellow

# Test register endpoint
Write-Host "`n2. Testing registration..."
$body = @{
    email = "test@example.com"
    password = "password123"
    name = "Test User"
} | ConvertTo-Json

try {
    $response = Invoke-RestMethod -Uri "$baseUrl/api/v1/auth/register" -Method Post -Body $body -ContentType "application/json"
    Write-Host "Registration successful: $($response.message)" -ForegroundColor Green
} catch {
    Write-Host "Registration failed: $_" -ForegroundColor Red
}

# Test login
Write-Host "`n3. Testing login..."
$loginBody = @{
    email = "test@example.com"
    password = "password123"
} | ConvertTo-Json

try {
    $response = Invoke-RestMethod -Uri "$baseUrl/api/v1/auth/login" -Method Post -Body $loginBody -ContentType "application/json"
    $token = $response.access_token
    Write-Host "Login successful! Token obtained" -ForegroundColor Green
    
    # Test getting products
    Write-Host "`n4. Testing products endpoint..."
    $headers = @{
        Authorization = "Bearer $token"
    }
    $response = Invoke-RestMethod -Uri "$baseUrl/api/v1/products" -Method Get -Headers $headers
    Write-Host "Products retrieved successfully" -ForegroundColor Green
    
    # Test creating order
    Write-Host "`n5. Testing order creation..."
    $orderBody = @{
        items = @(
            @{
                product_id = "prod_001"
                quantity = 2
                price = 99.99
            }
        )
        payment_method = "credit_card"
        shipping_address = "123 Test St, Nairobi, Kenya"
    } | ConvertTo-Json
    
    $response = Invoke-RestMethod -Uri "$baseUrl/api/v1/orders" -Method Post -Body $orderBody -ContentType "application/json" -Headers $headers
    Write-Host "Order created: $($response.order_id)" -ForegroundColor Green
    
} catch {
    Write-Host "Login failed: $_" -ForegroundColor Red
}

Write-Host "`nAPI testing completed!" -ForegroundColor Cyan