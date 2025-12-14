#!/bin/bash

# =========================================
# Log Analytics Project - Comprehensive Verification Script
# Checks all deliverables from Day 1-10
# =========================================

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

PASSED=0
FAILED=0
WARNINGS=0

# Helper functions
check_pass() {
    echo -e "${GREEN}✓${NC} $1"
    ((PASSED++))
}

check_fail() {
    echo -e "${RED}✗${NC} $1"
    ((FAILED++))
}

check_warn() {
    echo -e "${YELLOW}⚠${NC} $1"
    ((WARNINGS++))
}

print_section() {
    echo ""
    echo -e "${BLUE}========================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}========================================${NC}"
}

# =========================================
# DAY 1 - Project Setup & Architecture
# =========================================
print_section "DAY 1 - Project Setup & Architecture"

echo "Checking Docker Compose environment..."
if docker-compose ps &>/dev/null; then
    check_pass "Docker Compose is available"
else
    check_fail "Docker Compose not found"
fi

echo "Checking if containers are running..."
RUNNING_CONTAINERS=$(docker-compose ps --services --filter "status=running" 2>/dev/null | wc -l)
if [ "$RUNNING_CONTAINERS" -gt 0 ]; then
    check_pass "Containers are running ($RUNNING_CONTAINERS services)"
    docker-compose ps --format "table {{.Name}}\t{{.Status}}" 2>/dev/null | head -15
else
    check_fail "No containers are running. Run: docker-compose up -d"
fi

echo "Checking Git repository..."
if [ -d ".git" ]; then
    check_pass "Git repository initialized"
    if [ -f ".gitignore" ]; then
        check_pass "Git ignore file exists"
    else
        check_warn ".gitignore file not found"
    fi
else
    check_fail "Git repository not initialized. Run: git init"
fi

echo "Checking folder structure..."
REQUIRED_DIRS=("config" "scripts" "logs" "drivers" "hive-drivers")
for dir in "${REQUIRED_DIRS[@]}"; do
    if [ -d "$dir" ]; then
        check_pass "Directory '$dir' exists"
    else
        check_fail "Directory '$dir' missing"
    fi
done

echo "Checking README.md..."
if [ -f "README.md" ] && [ -s "README.md" ]; then
    check_pass "README.md exists and is not empty"
else
    check_warn "README.md is missing or empty"
fi

# =========================================
# DAY 2 - HDFS & Hive Setup
# =========================================
print_section "DAY 2 - HDFS & Hive Setup"

echo "Checking HDFS NameNode..."
if docker exec namenode hdfs dfsadmin -report &>/dev/null; then
    check_pass "HDFS NameNode is accessible"
else
    check_fail "HDFS NameNode not accessible"
fi

echo "Checking HDFS directories..."
HDFS_DIRS=("/logs/raw" "/logs/processed" "/lake/enriched_logs" "/lake/aggregated_metrics")
for dir in "${HDFS_DIRS[@]}"; do
    if docker exec namenode hdfs dfs -test -d "$dir" &>/dev/null; then
        check_pass "HDFS directory '$dir' exists"
    else
        check_warn "HDFS directory '$dir' missing (may be created dynamically)"
    fi
done

echo "Checking Hive Metastore..."
if docker exec hive-metastore ps aux | grep -q "[m]etastore" &>/dev/null || docker exec hive-metastore netstat -tuln | grep -q ":9083" &>/dev/null; then
    check_pass "Hive Metastore is running"
else
    check_fail "Hive Metastore not running"
fi

echo "Checking Hive Server2..."
if docker exec hive-server ps aux | grep -q "[h]iveserver2" &>/dev/null || docker exec hive-server netstat -tuln | grep -q ":10000" &>/dev/null; then
    check_pass "Hive Server2 is running"
else
    check_fail "Hive Server2 not running"
fi

echo "Checking Hive database 'log_analytics'..."
HIVE_DB_CHECK=$(docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -e "SHOW DATABASES;" 2>/dev/null | grep -i "log_analytics" || echo "")
if [ -n "$HIVE_DB_CHECK" ]; then
    check_pass "Hive database 'log_analytics' exists"
else
    check_warn "Hive database 'log_analytics' not found. May need to be created."
fi

# =========================================
# DAY 3 - Log Ingestion (Filebeat/Flume)
# =========================================
print_section "DAY 3 - Log Ingestion"

echo "Checking for log generator script..."
if [ -f "logs/fake_logs_generator.py" ]; then
    check_pass "Log generator script exists"
else
    check_warn "Log generator script not found"
fi

echo "Checking for log files..."
if [ -f "logs/system.log" ] && [ -s "logs/system.log" ]; then
    LOG_LINES=$(wc -l < logs/system.log 2>/dev/null || echo "0")
    if [ "$LOG_LINES" -gt 0 ]; then
        check_pass "Log file exists with $LOG_LINES lines"
    else
        check_warn "Log file exists but is empty"
    fi
else
    check_warn "Log file 'logs/system.log' not found or empty"
fi

# Note: Filebeat/Flume might not be in docker-compose, so we check if Kafka is receiving data instead
echo "Checking Kafka producer script..."
if [ -f "scripts/producer/kafka_producer.py" ]; then
    check_pass "Kafka producer script exists"
else
    check_warn "Kafka producer script not found"
fi

# =========================================
# DAY 4 - Kafka Architecture & Topics
# =========================================
print_section "DAY 4 - Kafka Architecture & Topics"

echo "Checking Kafka broker..."
if docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 &>/dev/null; then
    check_pass "Kafka broker is accessible"
else
    check_fail "Kafka broker not accessible"
fi

echo "Checking required Kafka topics..."
REQUIRED_TOPICS=("raw-logs" "parsed-logs" "aggregated-logs" "enriched-logs")
EXISTING_TOPICS=$(docker exec kafka kafka-topics --list --bootstrap-server kafka:9092 2>/dev/null)

for topic in "${REQUIRED_TOPICS[@]}"; do
    if echo "$EXISTING_TOPICS" | grep -q "^${topic}$"; then
        check_pass "Kafka topic '$topic' exists"
        
        # Check topic details
        TOPIC_INFO=$(docker exec kafka kafka-topics --describe --topic "$topic" --bootstrap-server kafka:9092 2>/dev/null)
        if echo "$TOPIC_INFO" | grep -q "retention.ms"; then
            RETENTION=$(echo "$TOPIC_INFO" | grep "retention.ms" | awk '{print $NF}')
            check_pass "  → Retention policy configured: $RETENTION"
        else
            check_warn "  → Retention policy not configured for '$topic'"
        fi
    else
        check_fail "Kafka topic '$topic' missing"
    fi
done

# =========================================
# DAY 5 - Spark Streaming Basic Pipeline
# =========================================
print_section "DAY 5 - Spark Streaming Basic Pipeline"

echo "Checking Spark Master..."
if docker exec spark-master ps aux | grep -q "[s]park" &>/dev/null; then
    check_pass "Spark Master is running"
else
    check_fail "Spark Master not running"
fi

echo "Checking Spark Worker..."
if docker exec spark-worker ps aux | grep -q "[s]park" &>/dev/null; then
    check_pass "Spark Worker is running"
else
    check_fail "Spark Worker not running"
fi

echo "Checking Spark streaming scripts..."
SPARK_SCRIPTS=("scripts/pyspark/spark_streaming_categorize.py" "scripts/pyspark/spark_streaming_aggregation.py")
for script in "${SPARK_SCRIPTS[@]}"; do
    if [ -f "$script" ]; then
        check_pass "Spark script '$(basename $script)' exists"
        
        # Check if script has key functions
        if grep -q "readStream\|writeStream" "$script" 2>/dev/null; then
            check_pass "  → Script contains streaming operations"
        fi
        if grep -q "kafka" "$script" 2>/dev/null; then
            check_pass "  → Script uses Kafka integration"
        fi
    else
        check_fail "Spark script '$script' missing"
    fi
done

# =========================================
# DAY 6 - Error Categorization
# =========================================
print_section "DAY 6 - Error Categorization"

echo "Checking categorization logic in Spark scripts..."
if grep -q "INFO\|WARN\|ERROR\|CRITICAL" scripts/pyspark/spark_streaming_categorize.py 2>/dev/null; then
    check_pass "Error categorization logic found in scripts"
    
    # Check for specific log levels
    CATEGORIES=("INFO" "WARN" "ERROR" "CRITICAL")
    for cat in "${CATEGORIES[@]}"; do
        if grep -q "$cat" scripts/pyspark/spark_streaming_categorize.py 2>/dev/null; then
            check_pass "  → Category '$cat' is defined"
        fi
    done
else
    check_fail "Error categorization logic not found"
fi

echo "Checking for Parquet/partitioned output..."
if grep -q "partitionBy\|parquet\|saveAsTable" scripts/pyspark/spark_streaming_categorize.py 2>/dev/null; then
    check_pass "Partitioning logic found in scripts"
else
    check_warn "Partitioning logic not found (may be in aggregation script)"
fi

# Check if clean_logs table exists in Hive
echo "Checking Hive table 'clean_logs'..."
HIVE_TABLE_CHECK=$(docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -e "SHOW TABLES;" 2>/dev/null | grep -i "clean_logs" || echo "")
if [ -n "$HIVE_TABLE_CHECK" ]; then
    check_pass "Hive table 'clean_logs' exists"
else
    check_warn "Hive table 'clean_logs' not found. May need to be created."
fi

# =========================================
# DAY 7 - Real-Time Aggregation
# =========================================
print_section "DAY 7 - Real-Time Aggregation"

echo "Checking aggregation script..."
if [ -f "scripts/pyspark/spark_streaming_aggregation.py" ]; then
    check_pass "Aggregation script exists"
    
    # Check for key metrics
    METRICS=("errors_per_minute" "requests_per_service" "response_time" "top_endpoints")
    for metric in "${METRICS[@]}"; do
        if grep -qi "$metric\|errors\|requests\|endpoint" scripts/pyspark/spark_streaming_aggregation.py 2>/dev/null; then
            check_pass "  → Metric calculation found (related to: $metric)"
        fi
    done
else
    check_fail "Aggregation script missing"
fi

echo "Checking aggregated data in HDFS..."
if docker exec namenode hdfs dfs -test -d /lake/aggregated_metrics &>/dev/null; then
    FILE_COUNT=$(docker exec namenode hdfs dfs -ls -R /lake/aggregated_metrics 2>/dev/null | grep -v "^d" | wc -l)
    if [ "$FILE_COUNT" -gt 0 ]; then
        check_pass "Aggregated data found in HDFS ($FILE_COUNT files)"
    else
        check_warn "Aggregated directory exists but no data files found"
    fi
else
    check_warn "Aggregated data directory not found in HDFS"
fi

echo "Checking Hive table 'aggregated_metrics'..."
HIVE_AGG_CHECK=$(docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -e "SHOW TABLES;" 2>/dev/null | grep -i "aggregated_metrics" || echo "")
if [ -n "$HIVE_AGG_CHECK" ]; then
    check_pass "Hive table 'aggregated_metrics' exists"
else
    check_warn "Hive table 'aggregated_metrics' not found. May need to be created."
fi

# =========================================
# DAY 8 - Build Hive Data Warehouse
# =========================================
print_section "DAY 8 - Build Hive Data Warehouse"

echo "Checking Hive tables..."
EXPECTED_TABLES=("raw_logs" "clean_logs" "aggregated_metrics")
HIVE_TABLES=$(docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -e "SHOW TABLES;" 2>/dev/null || echo "")

for table in "${EXPECTED_TABLES[@]}"; do
    if echo "$HIVE_TABLES" | grep -qi "$table"; then
        check_pass "Hive table '$table' exists"
        
        # Try to get table schema
        SCHEMA=$(docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -e "DESCRIBE $table;" 2>/dev/null || echo "")
        if [ -n "$SCHEMA" ]; then
            check_pass "  → Table schema accessible"
        fi
    else
        check_warn "Hive table '$table' not found"
    fi
done

echo "Checking for partitioned tables..."
# Check if any tables are partitioned (this would show in DESCRIBE EXTENDED)
if echo "$HIVE_TABLES" | grep -q "."; then
    check_pass "Hive tables exist (check partitions manually if needed)"
else
    check_warn "No Hive tables found"
fi

# =========================================
# DAY 9 - Business Queries
# =========================================
print_section "DAY 9 - Business Queries"

echo "Checking for query scripts..."
QUERY_FILES=$(find . -name "*.sql" -o -name "*query*.py" -o -name "*query*.sh" 2>/dev/null | grep -v node_modules | head -5)
if [ -n "$QUERY_FILES" ]; then
    check_pass "Query files found:"
    echo "$QUERY_FILES" | while read -r file; do
        echo "  → $file"
    done
else
    check_warn "No query scripts found (queries may be in documentation or run manually)"
fi

echo "Checking if data exists for querying..."
# Check if there's data in HDFS that can be queried
HDFS_DATA=$(docker exec namenode hdfs dfs -ls -R /lake 2>/dev/null | grep -v "^d" | head -5)
if [ -n "$HDFS_DATA" ]; then
    check_pass "Data files found in HDFS for querying"
else
    check_warn "No data files found in HDFS (may need to run pipelines first)"
fi

# =========================================
# DAY 10 - Superset Installation
# =========================================
print_section "DAY 10 - Superset Installation"

echo "Checking Superset container..."
if docker ps --format "{{.Names}}" | grep -q "^superset$"; then
    check_pass "Superset container exists"
    
    # Check if Superset is running
    if docker exec superset ps aux | grep -q "[s]uperset\|[g]unicorn" &>/dev/null; then
        check_pass "Superset service is running"
    else
        check_warn "Superset container exists but service may not be running"
    fi
else
    check_fail "Superset container not found"
fi

echo "Checking Superset configuration..."
if [ -f "config/superset/Dockerfile" ]; then
    check_pass "Superset Dockerfile exists"
else
    check_warn "Superset Dockerfile not found"
fi

if [ -f "config/superset/docker-entrypoint.sh" ]; then
    check_pass "Superset entrypoint script exists"
else
    check_warn "Superset entrypoint script not found"
fi

echo "Checking Superset port..."
if docker-compose ps superset 2>/dev/null | grep -q "5000"; then
    check_pass "Superset port 5000 is exposed"
    echo "  → Access Superset at: http://localhost:5000"
else
    check_warn "Superset port may not be properly exposed"
fi

# =========================================
# SUMMARY
# =========================================
print_section "VERIFICATION SUMMARY"

TOTAL=$((PASSED + FAILED + WARNINGS))
echo "Total checks: $TOTAL"
echo -e "${GREEN}Passed: $PASSED${NC}"
echo -e "${RED}Failed: $FAILED${NC}"
echo -e "${YELLOW}Warnings: $WARNINGS${NC}"

echo ""
echo "========================================="
echo "Quick Access URLs:"
echo "========================================="
echo "  • Spark Master UI:     http://localhost:8080"
echo "  • Hadoop NameNode UI:  http://localhost:9870"
echo "  • YARN ResourceManager: http://localhost:8088"
echo "  • Superset:             http://localhost:5000"
echo ""

if [ $FAILED -eq 0 ]; then
    echo -e "${GREEN}✓ All critical checks passed!${NC}"
    if [ $WARNINGS -gt 0 ]; then
        echo -e "${YELLOW}⚠ Some optional items need attention (see warnings above)${NC}"
    fi
    exit 0
else
    echo -e "${RED}✗ Some critical checks failed. Please review the errors above.${NC}"
    exit 1
fi
