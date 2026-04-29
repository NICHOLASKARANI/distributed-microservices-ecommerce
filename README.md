# Distributed Microservices E-commerce Platform

[![Go Version](https://img.shields.io/badge/Go-1.21+-00ADD8?logo=go)](https://golang.org)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-1.28+-326CE5?logo=kubernetes)](https://kubernetes.io)
[![Docker](https://img.shields.io/badge/Docker-24.0+-2496ED?logo=docker)](https://docker.com)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A production-ready, cloud-native e-commerce platform built with Go microservices, event-driven architecture, and Kubernetes.

## 🚀 Quick Start on Windows

### Prerequisites
1. Install Docker Desktop from https://docker.com
2. Enable WSL2 during Docker installation
3. Install Go: `choco install golang -y`
4. Install Make: `choco install make -y`

### Run Locally
```powershell
# Clone the repository
git clone https://github.com/NICHOLASKARANI/distributed-microservices-ecommerce.git
cd distributed-microservices-ecommerce

# Run setup script
.\setup.bat

# Test the API
.\test-api.ps1