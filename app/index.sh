#!/bin/bash
# index.sh - Complete indexing pipeline

# Step 1: Create index in HDFS
echo "STEP 1: Creating index in HDFS (MapReduce)"
/app/create_index.sh

if [ $? -ne 0 ]; then
    echo "ERROR: Index creation in HDFS failed!"
    exit 1
fi

echo "Index created successfully in HDFS"

# Step 2: Store index in Cassandra
echo "STEP 2: Storing index in Cassandra"
/app/store_index.sh

if [ $? -ne 0 ]; then
    echo "ERROR: Failed to store index in Cassandra!"
    exit 1
fi

echo "INDEXING COMPLETED SUCCESSFULLY!"
echo "  python3 /app/query.py 'your search query'"
