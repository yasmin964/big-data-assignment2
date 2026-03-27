#!/bin/bash
# store_index.sh - Load index data from HDFS to Cassandra

echo "Storing Index to Cassandra"

# Create keyspace and tables in Cassandra
echo "Creating schema in Cassandra..."

docker exec -i cassandra-server cqlsh << 'CQL'
CREATE KEYSPACE IF NOT EXISTS search_engine
WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE search_engine;

CREATE TABLE IF NOT EXISTS vocabulary (
    word TEXT PRIMARY KEY,
    document_frequency INT
);

CREATE TABLE IF NOT EXISTS inverted_index (
    word TEXT,
    doc_id TEXT,
    term_frequency INT,
    PRIMARY KEY (word, doc_id)
);

CREATE TABLE IF NOT EXISTS doc_stats (
    doc_id TEXT PRIMARY KEY,
    doc_title TEXT,
    doc_length INT
);

CREATE TABLE IF NOT EXISTS global_stats (
    stat_name TEXT PRIMARY KEY,
    stat_value TEXT
);

CREATE TABLE IF NOT EXISTS bm25_params (
    param_name TEXT PRIMARY KEY,
    param_value FLOAT
);

INSERT INTO bm25_params (param_name, param_value) VALUES ('k1', 1.2) IF NOT EXISTS;
INSERT INTO bm25_params (param_name, param_value) VALUES ('b', 0.75) IF NOT EXISTS;

CQL

echo " Schema created"

# Load global statistics
echo ""
echo "Loading global statistics..."
STATS_LINE=$(docker exec -it cluster-master hdfs dfs -cat /indexer/doc_stats/part-00000 | head -1)
TOTAL_DOCS=$(echo $STATS_LINE | cut -f1)
AVG_LENGTH=$(echo $STATS_LINE | cut -f2)

docker exec -i cassandra-server cqlsh -e "
USE search_engine;
INSERT INTO global_stats (stat_name, stat_value) VALUES ('total_docs', '$TOTAL_DOCS');
INSERT INTO global_stats (stat_name, stat_value) VALUES ('avg_doc_length', '$AVG_LENGTH');
"
echo "  Total documents: $TOTAL_DOCS"
echo "  Average length: $AVG_LENGTH"

# Load document statistics
echo ""
echo "Loading document statistics..."
DOC_STATS=$(echo $STATS_LINE | cut -f3)
count=0
IFS=',' read -ra DOCS <<< "$DOC_STATS"
for doc in "${DOCS[@]}"; do
    DOC_ID=$(echo $doc | cut -d':' -f1)
    DOC_LEN=$(echo $doc | cut -d':' -f2)

    docker exec -i cassandra-server cqlsh -e "
    USE search_engine;
    INSERT INTO doc_stats (doc_id, doc_length) VALUES ('$DOC_ID', $DOC_LEN);
    " 2>/dev/null
    count=$((count + 1))
    if [ $((count % 100)) -eq 0 ]; then
        echo "  Processed $count documents..."
    fi
done
echo "  Loaded $count document statistics"

# Load vocabulary and inverted index
echo ""
echo "Loading vocabulary and inverted index..."

docker exec -it cluster-master hdfs dfs -cat /indexer/term_index/part-00000 | while IFS=$'\t' read -r word postings; do
    df=$(echo "$postings" | tr ',' '\n' | wc -l)

    docker exec -i cassandra-server cqlsh -e "
    USE search_engine;
    INSERT INTO vocabulary (word, document_frequency) VALUES ('$word', $df);
    " 2>/dev/null

    IFS=',' read -ra POSTINGS <<< "$postings"
    for posting in "${POSTINGS[@]}"; do
        DOC_ID=$(echo $posting | cut -d':' -f1)
        TF=$(echo $posting | cut -d':' -f2)

        docker exec -i cassandra-server cqlsh -e "
        USE search_engine;
        INSERT INTO inverted_index (word, doc_id, term_frequency) VALUES ('$word', '$DOC_ID', $TF);
        " 2>/dev/null
    done
done

echo "Inverted index loaded"

# Verify
echo ""
echo "Verifying..."
docker exec -i cassandra-server cqlsh -e "
USE search_engine;
SELECT * FROM global_stats;
SELECT COUNT(*) FROM vocabulary;
SELECT COUNT(*) FROM inverted_index;
SELECT * FROM vocabulary LIMIT 5;
"

echo " Index stored successfully in Cassandra!"
EOF

chmod +x store_index.sh