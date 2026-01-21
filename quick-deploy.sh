#!/bin/bash
# quick-deploy.sh - New-API 集群快速部署脚本
# 完整部署流程：30分钟内完成全量日志系统集群部署

set -e

echo "🚀 New-API 集群部署 - 全量日志系统"
echo ""

# 检查 kubectl
if ! command -v kubectl &> /dev/null; then
    echo "❌ 错误: kubectl 未安装"
    exit 1
fi

# 检查集群连接
echo "📡 检查集群连接..."
if ! kubectl cluster-info &> /dev/null; then
    echo "❌ 错误: 无法连接到 Kubernetes 集群"
    exit 1
fi
echo "✅ 集群连接正常"
echo ""

# 1. 创建命名空间和配置
echo "📦 创建命名空间和配置..."
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secret.yaml
echo "✅ 配置已创建"
echo ""

# 2. 部署 Kafka 集群
echo "🔧 部署 Kafka 集群..."
kubectl apply -f k8s/kafka-cluster.yaml
echo "⏳ 等待 Kafka 就绪（最多 5 分钟）..."

# 等待 Kafka 集群就绪
for i in {1..30}; do
    if kubectl wait --for=condition=ready kafka kafka-cluster -n kafka --timeout=10s 2>/dev/null; then
        echo "✅ Kafka 集群已就绪"
        break
    fi
    if [ $i -eq 30 ]; then
        echo "❌ Kafka 集群启动超时"
        exit 1
    fi
    echo "等待中... ($i/30)"
    sleep 10
done

# 3. 创建 Kafka Topic
echo "📝 创建 Kafka Topic..."
kubectl apply -f k8s/kafka-topic.yaml
echo "✅ Kafka Topic 已创建"
echo ""

# 4. 部署应用
echo "🚀 部署应用..."
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/log-worker-deployment.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/ingress.yaml
echo "✅ 应用已部署"
echo ""

# 5. 等待 Pod 启动
echo "⏳ 等待 Pod 启动..."
kubectl wait --for=condition=ready pod -l app=new-api -n new-api --timeout=180s || true
kubectl wait --for=condition=ready pod -l app=log-worker -n new-api --timeout=180s || true
echo ""

# 完成
echo "✅ 部署完成！"
echo ""
echo "📊 查看状态:"
echo "  kubectl get pods -n new-api"
echo "  kubectl get kafka -n kafka"
echo "  kubectl get svc -n new-api"
echo ""
echo "📋 查看日志:"
echo "  kubectl logs -n new-api -l app=new-api -f"
echo "  kubectl logs -n new-api -l app=log-worker -f"
echo ""
echo "🌐 访问应用:"
echo "  http://api.yourdomain.com  # 修改为你的域名"
