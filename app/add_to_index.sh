#!/bin/bash
# add_to_index.sh - Add a new document to the index
# Usage: ./add_to_index.sh <path_to_text_file>

if [ $# -eq 0 ]; then
    exit 1
fi

INPUT_FILE="$1"

if [ ! -f "$INPUT_FILE" ]; then
    echo "ERROR: File $INPUT_FILE not found!"
    exit 1
fi

echo "Adding new document to index"
echo "File: $INPUT_FILE"

# Generate document ID (timestamp + random)
DOC_ID=$(date +%s)_$RANDOM
DOC_TITLE=$(basename "$INPUT_FILE" .txt | sed 's/_/ /g')

echo "Document ID: $DOC_ID"
echo "Document Title: $DOC_TITLE"

# Read file content
DOC_TEXT=$(cat "$INPUT_FILE")

# Create temporary file in format for MapReduce
echo -e "$DOC_ID\t$DOC_TITLE\t$DOC_TEXT" > /tmp/new_doc.txt

echo ""
echo "Step 1: Adding document to HDFS..."
# Add to HDFS documents folder
hdfs dfs -put -f /tmp/new_doc.txt /data/${DOC_ID}_${DOC_TITLE}.txt

# Append to input data for MapReduce
echo "$DOC_ID\t$DOC_TITLE\t$DOC_TEXT" | hdfs dfs -appendToFile - /input/data

echo "Step 2: Updating index incrementally..."
# Create a temporary index for new document only
hadoop jar /usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.reduces=1 \
    -input /tmp/new_doc.txt \
    -output /tmp/new_index_temp \
    -mapper "python3 /app/mapreduce/mapper1.py" \
    -reducer "python3 /app/mapreduce/reducer1.py" \
    -file /app/mapreduce/mapper1.py \
    -file /app/mapreduce/reducer1.py

# Update Cassandra with new entries
spark-submit \
    --master local[*] \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.1.0 \
    --conf spark.cassandra.connection.host=cassandra-server \
    << 'PYEOF'
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
new_index = spark.read.option("delimiter", "\t").csv("/tmp/new_index_temp/part-00000")
new_index = new_index.toDF("word", "postings")
new_index.write.format("org.apache.spark.sql.cassandra").mode("append").options(table="inverted_index", keyspace="search_engine").save()
print("Index updated in Cassandra")
spark.stop()
PYEOF

# Clean up
hdfs dfs -rm -r -f /tmp/new_index_temp
rm /tmp/new_doc.txt

echo "Document added successfully!"
echo "Document ID: $DOC_ID"
