#!/bin/bash
echo "Starting MapReduce Indexing Pipeline"

echo "Uploading scripts to HDFS..."
hdfs dfs -mkdir -p /mapreduce
hdfs dfs -put -f /app/mapreduce/mapper1.py /mapreduce/
hdfs dfs -put -f /app/mapreduce/reducer1.py /mapreduce/
hdfs dfs -put -f /app/mapreduce/mapper2.py /mapreduce/
hdfs dfs -put -f /app/mapreduce/reducer2.py /mapreduce/

echo "Checking HDFS scripts:"
hdfs dfs -ls /mapreduce/

hdfs dfs -rm -r -f /indexer/term_index
hdfs dfs -rm -r -f /indexer/doc_stats

echo "Step 1: Building inverted index..."

hadoop jar /usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.reduces=1 \
    -files hdfs://cluster-master:9000/mapreduce/mapper1.py,hdfs://cluster-master:9000/mapreduce/reducer1.py \
    -mapper "python3 mapper1.py" \
    -reducer "python3 reducer1.py" \
    -input /input/data \
    -output /indexer/term_index

if [ $? -ne 0 ]; then
    echo "ERROR: First job failed!"
    exit 1
fi

echo "Step 2: Calculating document statistics..."

hadoop jar /usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -D mapreduce.job.reduces=1 \
    -files hdfs://cluster-master:9000/mapreduce/mapper2.py,hdfs://cluster-master:9000/mapreduce/reducer2.py \
    -mapper "python3 mapper2.py" \
    -reducer "python3 reducer2.py" \
    -input /input/data \
    -output /indexer/doc_stats

if [ $? -ne 0 ]; then
    echo "ERROR: Second job failed!"
    exit 1
fi

echo "SUCCESS!"
echo "Sample output:"
hdfs dfs -cat /indexer/term_index/part-00000 | head -5
echo ""
hdfs dfs -cat /indexer/doc_stats/part-00000
