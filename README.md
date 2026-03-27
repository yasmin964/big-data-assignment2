```markdown
# Big Data Assignment 2: Simple Search Engine using Hadoop MapReduce

## Overview
This project implements a simple search engine using Hadoop MapReduce for indexing and BM25 algorithm for ranking. The system processes Wikipedia articles, builds an inverted index, stores it in Cassandra, and provides search functionality.

## Features
- **Data Preparation**: PySpark processes Wikipedia parquet files and creates text documents in HDFS
- **Indexing**: Hadoop MapReduce builds inverted index with 34,534 unique words and 238,583 entries
- **Storage**: Cassandra stores vocabulary, inverted index, and document statistics
- **Search**: BM25 algorithm ranks documents and returns top 10 results

## How to Run

### Prerequisites
- Docker
- Docker Compose

### Step 1: Prepare Dataset
Download a parquet file (e.g., `i.parquet`) from the Wikipedia dataset and place it in the project folder.

### Step 2: Start Services
```bash
docker compose up
```
This starts three containers:
- `cluster-master` - Hadoop master node
- `cluster-slave-1` - Hadoop worker node  
- `cassandra-server` - Cassandra database

The master node automatically runs `app/app.sh` as the entrypoint.

### Step 3: Run Search Queries
After services are running, execute search queries:
```bash
./search.sh "the"
./search.sh "a"
./search.sh "or"
```

## Results (example)
- **Documents processed**: 1000
- **Unique words**: 34,534
- **Index entries**: 238,583
- **Search queries**: Returns top 10 documents with BM25 scores

