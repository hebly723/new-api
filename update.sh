#!/bin/bash
# update.sh - 滚动更新脚本

set -e

GREEN='\033[0;32m'
NC='\033[0m'

if [ -z "$1" ]; then
    echo "用法: $0 <镜像地址>"
    echo "示例: $0 your-registry/new-api:v1.1.0"
    exit 1
fi

NEW_IMAGE="$1"

echo "🔄 开始滚动更新..."
echo "新镜像: $NEW_IMAGE"
echo ""

# 更新 New-API
echo "更新 New-API..."
kubectl set image deployment/new-api \
    new-api=$NEW_IMAGE \
    -n new-api

# 等待滚动更新完成
echo "等待滚动更新完成..."
kubectl rollout status deployment/new-api -n new-api

# 检查更新状态
echo ""
echo "检查 Pod 状态..."
kubectl get pods -n new-api -l app=new-api

echo ""
echo -e "${GREEN}✅ 更新完成${NC}"
echo ""
echo "如果更新失败，执行回滚:"
echo "  kubectl rollout undo deployment/new-api -n new-api"
