#!/bin/bash
# debug.sh - 故障排查脚本

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

echo "🔍 New-API 集群故障排查"
echo "=========================="
echo ""

# 1. 检查 Pod 状态
echo -e "${YELLOW}1. 检查 Pod 状态${NC}"
kubectl get pods -n new-api
echo ""

# 2. 检查有问题的 Pod
PROBLEM_PODS=$(kubectl get pods -n new-api --no-headers | grep -v "Running\|Succeeded" | awk '{print $1}')
if [ -n "$PROBLEM_PODS" ]; then
    echo -e "${RED}发现异常 Pod:${NC}"
    for pod in $PROBLEM_PODS; do
        echo ""
        echo "Pod: $pod"
        kubectl describe pod -n new-api $pod | tail -20
        echo ""
        echo "日志:"
        kubectl logs -n new-api $pod --tail=50 || true
    done
else
    echo -e "${GREEN}✅ 所有 Pod 状态正常${NC}"
fi
echo ""

# 3. 检查 Kafka
echo -e "${YELLOW}2. 检查 Kafka${NC}"
kubectl get kafka -n kafka
kubectl get kafkatopic -n kafka
echo ""

# 4. 检查 Kafka 连接
echo -e "${YELLOW}3. 测试 Kafka 连接${NC}"
NEW_API_POD=$(kubectl get pods -n new-api -l app=new-api --no-headers | grep Running | head -1 | awk '{print $1}')
if [ -n "$NEW_API_POD" ]; then
    echo "从 Pod $NEW_API_POD 测试 Kafka 连接..."
    kubectl exec -n new-api $NEW_API_POD -- \
        nc -zv kafka-0.kafka-headless.kafka.svc.cluster.local 9092 || echo "Kafka 连接失败"
else
    echo -e "${RED}没有运行中的 New-API Pod${NC}"
fi
echo ""

# 5. 检查 Consumer Lag
echo -e "${YELLOW}4. 检查 Consumer Lag${NC}"
LOG_WORKER_POD=$(kubectl get pods -n new-api -l app=log-worker --no-headers | grep Running | head -1 | awk '{print $1}')
if [ -n "$LOG_WORKER_POD" ]; then
    echo "检查 Consumer Lag..."
    kubectl exec -n new-api $LOG_WORKER_POD -- \
        kafka-consumer-groups.sh --bootstrap-server kafka-0.kafka-headless.kafka:9092 \
        --group log-consumer-group --describe || echo "无法获取 Consumer Lag"
else
    echo -e "${RED}没有运行中的 Log Worker Pod${NC}"
fi
echo ""

# 6. 检查资源使用
echo -e "${YELLOW}5. 检查资源使用${NC}"
kubectl top pods -n new-api
echo ""
kubectl top nodes
echo ""

# 7. 检查 HPA
echo -e "${YELLOW}6. 检查 HPA 状态${NC}"
kubectl get hpa -n new-api
echo ""

# 8. 检查最近的日志
echo -e "${YELLOW}7. 检查最近的日志${NC}"
echo "New-API 日志（最后 20 行）:"
kubectl logs -n new-api -l app=new-api --tail=20 --max-log-requests=10
echo ""
echo "Log Worker 日志（最后 20 行）:"
kubectl logs -n new-api -l app=log-worker --tail=20 --max-log-requests=10
echo ""

# 9. 检查事件
echo -e "${YELLOW}8. 检查最近的事件${NC}"
kubectl get events -n new-api --sort-by='.lastTimestamp' | tail -20
echo ""

echo -e "${GREEN}✅ 故障排查完成${NC}"
