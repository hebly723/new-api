#!/bin/bash
# rollback.sh - 快速回滚脚本

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

echo "🔄 New-API 回滚"
echo "================"
echo ""

# 确认回滚
echo -e "${YELLOW}警告: 此操作将回滚到上一个版本${NC}"
read -p "是否继续? (y/n) " -n 1 -r
echo
if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "回滚已取消"
    exit 0
fi

# 回滚 New-API
echo "回滚 New-API..."
kubectl rollout undo deployment/new-api -n new-api

# 回滚 Log Worker
echo "回滚 Log Worker..."
kubectl rollout undo deployment/log-worker -n new-api

# 等待回滚完成
echo "等待回滚完成..."
kubectl rollout status deployment/new-api -n new-api
kubectl rollout status deployment/log-worker -n new-api

echo ""
echo -e "${GREEN}✅ 回滚完成${NC}"
echo ""
echo "当前版本:"
kubectl get pods -n new-api -l app=new-api
