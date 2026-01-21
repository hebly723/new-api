#!/bin/bash
# cleanup.sh - 清理和卸载脚本

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
NC='\033[0m'

echo "🧹 清理 New-API 集群部署"
echo "=========================="
echo ""

# 确认清理
echo -e "${RED}警告: 此操作将删除所有 New-API 相关资源${NC}"
read -p "是否继续? (y/n) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "清理已取消"
    exit 0
fi

# 删除 Ingress
echo "删除 Ingress..."
kubectl delete -f k8s/ingress.yaml --ignore-not-found=true

# 删除 Service
echo "删除 Service..."
kubectl delete -f k8s/service.yaml --ignore-not-found=true

# 删除 Deployment
echo "删除 Deployment..."
kubectl delete -f k8s/deployment.yaml --ignore-not-found=true
kubectl delete -f k8s/log-worker-deployment.yaml --ignore-not-found=true

# 删除 Kafka Topic
echo "删除 Kafka Topic..."
kubectl delete -f k8s/kafka-topic.yaml --ignore-not-found=true

# 删除 Kafka 集群（可选）
read -p "是否删除 Kafka 集群? (y/n) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "删除 Kafka 集群..."
    kubectl delete -f k8s/kafka-cluster.yaml --ignore-not-found=true
fi

# 删除 ConfigMap 和 Secret
echo "删除配置..."
kubectl delete -f k8s/configmap.yaml --ignore-not-found=true
kubectl delete -f k8s/secret.yaml --ignore-not-found=true

# 删除命名空间（可选）
read -p "是否删除命名空间 new-api? (y/n) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    echo "删除命名空间..."
    kubectl delete namespace new-api --ignore-not-found=true
fi

# 等待 Pod 删除
echo "等待 Pod 删除..."
kubectl wait --for=delete pod -l app=new-api -n new-api --timeout=60s || true
kubectl wait --for=delete pod -l app=log-worker -n new-api --timeout=60s || true

echo ""
echo -e "${GREEN}✅ 清理完成${NC}"
