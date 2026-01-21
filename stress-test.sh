#!/bin/bash
# stress-test.sh - 压力测试脚本

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m'

API_URL="${API_URL:-http://new-api.new-api.svc.cluster.local}"
TOKEN="${TOKEN:-your_token_here}"
REQUESTS="${REQUESTS:-100000}"
CONCURRENCY="${CONCURRENCY:-1000}"

echo "🔥 压力测试"
echo "========================"
echo "API: $API_URL"
echo "请求数: $REQUESTS"
echo "并发数: $CONCURRENCY"
echo ""

# 检查 Apache Bench
if ! command -v ab &> /dev/null; then
    echo "❌ Apache Bench 未安装"
    echo "安装: apt-get install -y apache2-utils"
    exit 1
fi

# 创建测试数据
cat > /tmp/payload.json <<EOF
{
  "model": "gpt-4",
  "messages": [{"role": "user", "content": "Hello"}]
}
EOF

# 检查 API 是否可访问
echo -e "${YELLOW}检查 API 连接...${NC}"
if ! curl -s -f "$API_URL/api/status" > /dev/null; then
    echo "❌ API 不可访问: $API_URL"
    exit 1
fi
echo -e "${GREEN}✅ API 连接正常${NC}"
echo ""

# 获取当前 Pod 数量
POD_COUNT=$(kubectl get pods -n new-api -l app=new-api --no-headers | wc -l)
echo "当前 Pod 数量: $POD_COUNT"
echo ""

# 执行压力测试
echo "开始压力测试..."
ab -n $REQUESTS -c $CONCURRENCY \
   -T application/json \
   -H "Authorization: Bearer $TOKEN" \
   -p /tmp/payload.json \
   "$API_URL/v1/chat/completions"

echo ""
echo -e "${GREEN}✅ 测试完成${NC}"
echo ""
echo "查看 Pod 资源使用:"
kubectl top pods -n new-api -l app=new-api
