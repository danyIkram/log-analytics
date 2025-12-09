#!/bin/bash
set -e

# Activate virtual environment first (if it exists)
if [ -f /app/.venv/bin/activate ]; then
    source /app/.venv/bin/activate
    PYTHON_CMD=python
else
    # Fallback: try to find python in venv or use system python
    if [ -f /app/.venv/bin/python ]; then
        PYTHON_CMD=/app/.venv/bin/python
    else
        PYTHON_CMD=python3
    fi
fi

# Find pip - try multiple locations
PIP_CMD=""
if command -v pip >/dev/null 2>&1; then
    PIP_CMD="pip"
elif [ -f /app/.venv/bin/pip ]; then
    PIP_CMD="/app/.venv/bin/pip"
elif command -v pip3 >/dev/null 2>&1; then
    PIP_CMD="pip3"
elif $PYTHON_CMD -m pip --version >/dev/null 2>&1; then
    PIP_CMD="$PYTHON_CMD -m pip"
else
    echo "pip not found, attempting to install..."
    # Try to get pip using ensurepip or get-pip.py
    $PYTHON_CMD -m ensurepip --user 2>/dev/null && PIP_CMD="$PYTHON_CMD -m pip" || \
    (curl -sSL https://bootstrap.pypa.io/get-pip.py | $PYTHON_CMD - --user 2>/dev/null && PIP_CMD="$PYTHON_CMD -m pip") || \
    echo "Warning: Could not find or install pip"
fi

if [ -z "$PIP_CMD" ]; then
    echo "ERROR: pip is not available and could not be installed"
    exit 1
fi

echo "Using pip: $PIP_CMD"

# Add user site-packages to PYTHONPATH if it exists (allow failure)
set +e
USER_SITE=$($PYTHON_CMD -m site --user-site 2>/dev/null)
USER_BASE=$($PYTHON_CMD -m site --user-base 2>/dev/null)
set -e
if [ -n "$USER_SITE" ] && [ -d "$USER_SITE" ]; then
    export PYTHONPATH="${USER_SITE}:${PYTHONPATH}"
    echo "Added user site-packages to PYTHONPATH: $USER_SITE"
elif [ -n "$USER_BASE" ]; then
    # Fallback: try to construct the path
    USER_LIB="${USER_BASE}/lib/python*/site-packages"
    if [ -d "$(echo $USER_LIB | head -1)" ]; then
        export PYTHONPATH="$(echo $USER_LIB | head -1):${PYTHONPATH}"
        echo "Added user lib to PYTHONPATH: $(echo $USER_LIB | head -1)"
    fi
fi
# Also add common user installation locations
# Find Python version
PYTHON_VERSION=$($PYTHON_CMD -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')" 2>/dev/null || echo "3.10")
for path in "$HOME/.local/lib/python${PYTHON_VERSION}/site-packages" "/app/superset_home/.local/lib/python${PYTHON_VERSION}/site-packages" "/home/superset/.local/lib/python${PYTHON_VERSION}/site-packages"; do
    if [ -d "$path" ]; then
        export PYTHONPATH="$path:${PYTHONPATH}"
        echo "Added to PYTHONPATH: $path"
    fi
done
# Verify PYTHONPATH
echo "Final PYTHONPATH: $PYTHONPATH"

# Install required Python packages if not already installed (to user directory to avoid permission issues)
echo "Checking and installing required Python packages..."
set +e
$PYTHON_CMD -c "import psycopg2" 2>/dev/null
PSYCOPG2_IMPORTED=$?
set -e
if [ $PSYCOPG2_IMPORTED -ne 0 ]; then
    echo "Installing psycopg2-binary..."
    $PIP_CMD install --user --no-cache-dir psycopg2-binary || {
        echo "Failed with --user, trying without..."
        $PIP_CMD install --no-cache-dir psycopg2-binary
    }
    # Update PYTHONPATH after installation
    set +e
    INSTALLED_SITE=$($PYTHON_CMD -m site --user-site 2>/dev/null)
    set -e
    if [ -n "$INSTALLED_SITE" ] && [ -d "$INSTALLED_SITE" ]; then
        export PYTHONPATH="${INSTALLED_SITE}:${PYTHONPATH}"
        echo "Updated PYTHONPATH after psycopg2 installation: $INSTALLED_SITE"
    fi
fi

set +e
$PYTHON_CMD -c "import pyhive" 2>/dev/null
PYHIVE_IMPORTED=$?
set -e
if [ $PYHIVE_IMPORTED -ne 0 ]; then
    echo "Installing pyhive and dependencies..."
    $PIP_CMD install --user --no-cache-dir pyhive[hive] thrift thrift-sasl sasl || {
        echo "Failed with --user, trying without..."
        $PIP_CMD install --no-cache-dir pyhive[hive] thrift thrift-sasl sasl
    }
    # Update PYTHONPATH after installation
    set +e
    INSTALLED_SITE=$($PYTHON_CMD -m site --user-site 2>/dev/null)
    set -e
    if [ -n "$INSTALLED_SITE" ] && [ -d "$INSTALLED_SITE" ]; then
        export PYTHONPATH="${INSTALLED_SITE}:${PYTHONPATH}"
        echo "Updated PYTHONPATH after pyhive installation: $INSTALLED_SITE"
    fi
fi

# Wait for PostgreSQL to be ready using Python from venv
echo "Waiting for PostgreSQL to be ready..."
$PYTHON_CMD << EOF
import time
import psycopg2
import sys

max_retries = 30
retry_count = 0

while retry_count < max_retries:
    try:
        conn = psycopg2.connect(
            host="hive-metastore-postgresql",
            port=5432,
            database="metastore",
            user="hive",
            password="hive"
        )
        conn.close()
        print("PostgreSQL is up!")
        sys.exit(0)
    except (psycopg2.OperationalError, ImportError) as e:
        retry_count += 1
        if retry_count >= max_retries:
            print(f"Failed to connect to PostgreSQL after {max_retries} retries: {e}")
            sys.exit(1)
        print(f"PostgreSQL is unavailable - sleeping (attempt {retry_count}/{max_retries})")
        time.sleep(2)
EOF

if [ $? -ne 0 ]; then
    echo "Failed to connect to PostgreSQL"
    exit 1
fi

# Ensure SUPERSET_HOME directory exists and is writable
echo "Ensuring SUPERSET_HOME directory exists..."
mkdir -p $SUPERSET_HOME
chmod 755 $SUPERSET_HOME || true

# Remove any existing SQLite database files to force PostgreSQL usage
echo "Checking for existing SQLite databases..."
find $SUPERSET_HOME -name "*.db" -type f -delete 2>/dev/null || true
echo "Cleaned up any SQLite database files"

# Initialize Superset database if not already initialized
echo "Running database migrations..."
superset db upgrade

# Check if admin user exists, if not create it
echo "Checking for admin user..."
if ! superset fab list-users | grep -q "admin"; then
    echo "Creating admin user..."
    superset fab create-admin \
        --username admin \
        --firstname Superset \
        --lastname Admin \
        --email admin@superset.com \
        --password admin || echo "Admin user may already exist"
fi

# Initialize Superset (only if needed)
echo "Initializing Superset..."
superset init || echo "Superset already initialized"

# Start Superset
echo "Starting Superset..."
exec superset run --host 0.0.0.0 --port 8088

