#!/bin/bash
# run_query.sh - Run query with proper PYTHONPATH

export PYTHONPATH=$PYTHONPATH:/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.5-src.zip

python3 /app/query.py "$@"
