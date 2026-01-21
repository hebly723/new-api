#!/bin/bash
# deploy.sh - 完整部署脚本（包含所有组件）

set -e

# 颜色输出
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

log_info() {
    echo -e "${GREEN}✅ $1${NC}"
}

log_warn() {
    echo -e "${YELLOW}⚠️  $1${NC}"
}

log_error() {
    echo -e "${RED}❌ $1${NC}"
}

echo "🚀 New-API 集群完整部署"
echo "=============================="
echo ""

# 前置检查
log_info "前置检查..."

if ! command -v kubectl &> /dev/null; then
    log_error "kubectl 未安装"
    exit 1
fi

if ! kubectl cluster-info &> /dev/null; then
    log_error "无法连接到 Kubernetes 集群"
    exit 1
fi

log_info "集群连接正常"
echo ""

# 检查必要的配置
log_info "检查配置文件..."
CONFIG_FILES=(
    "k8s/namespace.yaml"
    "k8s/configmap.yaml"
    "k8s/secret.yaml"
    "k8s/deployment.yaml"
    "k8s/log-worker-deployment.yaml"
    "k8s/service.yaml"
    "k8s/ingress.yaml"
    "k8s/kafka-cluster.yaml"
    "k8s/kafka-topic.yaml"
)

for file in "${CONFIG_FILES[@]}"; do
    if [ ! -f "$file" ]; then
        log_error "配置文件不存在: $file"
        exit 1
    fi
done

log_info "所有配置文件已找到"

# 提醒用户修改配置
log_warn "请确认以下配置已修改："
echo "  1. k8s/secret.yaml 中的密码"
echo "  2. k8s/deployment.yaml 中的镜像地址"
echo "  3. k8s/ingress.yaml 中的域名"
echo ""

read -p "是否继续部署? (y/n) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    log_warn "部署已取消"
    exit 0
fi

# 开始部署
log_info "开始部署..."
echo ""

# Step 1: 创建命名空间
log_info "Step 1/8: 创建命名空间"
kubectl apply -f k8s/namespace.yaml

# Step 2: 创建配置和密钥
log_info "Step 2/8: 创建配置和密钥"
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml

# Step 3: 部署 Kafka
log_info "Step 3/8: 部署 Kafka 集群"
kubectl apply -f k8s/kafka-cluster.yaml

log_info "等待 Kafka 就绪（最多 5 分钟）..."
for i in {1..30}; do
    if kubectl get kafka kafka-cluster -n kafka &> /dev/null; then
        if kubectl wait --for=condition=ready kafka kafka-cluster -n kafka --timeout=10s 2>/dev/null; then
            break
        fi
    fi
    if [ $i -eq 30 ]; then
        log_error "Kafka 启动超时"
        exit 1
    fi
    echo "等待中... ($i/30)"
    sleep 10
done
log_info "Kafka 集群已就绪"

# Step 4: 创建 Kafka Topic
log_info "Step 4/8: 创建 Kafka Topic 和用户"
kubectl apply -f k8s/kafka-topic.yaml

# Step 5: 部署 New-API
log_info "Step 5/8: 部署 New-API 应用"
kubectl apply -f k8s/deployment.yaml

# Step 6: 部署 Log Worker
log_info "Step 6/8: 部署 Log Worker"
kubectl apply -f k8s/log-worker-deployment.yaml

# Step 7: 创建 Service
log_info "Step 7/8: 创建 Service"
kubectl apply -f k8s/service.yaml

# Step 8: 创建 Ingress
log_info "Step 8/8: 创建 Ingress"
kubectl apply -f k8s/ingress.yaml

# 等待 Pod 就绪
log_info "等待应用 Pod 就绪..."
kubectl rollout status deployment/new-api -n new-api --timeout=300s || true
kubectl rollout status deployment/log-worker -n new-api --timeout=300s || true

# 部署完成
echo ""
log_info "部署完成！"
echo ""
echo "📊 资源状态:"
kubectl get all -n new-api
echo ""
kubectl get kafka -n kafka
echo ""
kubectl get kafkatopic -n kafka
echo ""

log_info "常用命令:"
echo "  查看日志:   kubectl logs -n new-api -l app=new-api -f"
echo "  查看状态:   kubectl get pods -n new-api"
echo "  扩容:       kubectl scale deployment/new-api -n new-api --replicas=10"
echo "  更新:       kubectl set image deployment/new-api new-api=your-image:v2 -n new-api"
echo "  回滚:       kubectl rollout undo deployment/new-api -n new-api"
echo ""

log_info "访问应用:"
echo "  Ingress:    http://api.yourdomain.com"
echo "  Service:    kubectl port-forward svc/new-api 3000:80 -n new-api"
