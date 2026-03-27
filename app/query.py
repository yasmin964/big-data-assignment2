#!/usr/bin/env python3
"""
BM25 Search Engine using PySpark RDD API (compatible with Spark 2.x)
"""
import sys
import re
import math
from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext

# BM25 parameters
K1 = 1.2
B = 0.75

def tokenize(text):
    """Simple tokenizer"""
    return re.findall(r'[a-z]+', text.lower())

def main():
    if len(sys.argv) < 2:
        print("Usage: python3 query.py 'your search query'")
        sys.exit(1)
    
    query = ' '.join(sys.argv[1:])
    print(f"QUERY: {query}")

    # Tokenize query
    query_terms = list(set(tokenize(query)))
    print(f"Query terms: {query_terms}")
    
    if not query_terms:
        print("No valid terms in query")
        return
    
    # Create Spark context (Spark 2.x compatible)
    conf = SparkConf().setAppName('BM25 Search Engine').setMaster("local[*]")
    sc = SparkContext(conf=conf)
    sqlContext = SQLContext(sc)
    
    print("Loading data from Cassandra...")

    # Load global stats using Cassandra connector
    try:
        df = sqlContext.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="global_stats", keyspace="search_engine") \
            .load()
        
        stats = df.rdd.collectAsMap()
        N = float(stats.get('total_docs', 0))
        avgdl = float(stats.get('avg_doc_length', 0))
        print(f"Total documents: {N}")
        print(f"Average document length: {avgdl:.2f}")
        
        # Load vocabulary
        vocab_df = sqlContext.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="vocabulary", keyspace="search_engine") \
            .load()
        
        # Filter by query terms
        vocab_df_filtered = vocab_df.filter("word IN ({})".format(','.join(["'{}'".format(w) for w in query_terms])))
        vocab_dict = vocab_df_filtered.rdd.map(lambda row: (row.word, row.document_frequency)).collectAsMap()
        print(f"Vocabulary loaded: {len(vocab_dict)} terms found")
        
        # Load inverted index
        index_df = sqlContext.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="inverted_index", keyspace="search_engine") \
            .load()
        
        index_df_filtered = index_df.filter("word IN ({})".format(','.join(["'{}'".format(w) for w in query_terms if w in vocab_dict])))
        index_rdd = index_df_filtered.rdd.map(lambda row: (row.word, (row.doc_id, row.term_frequency)))
        print(f"Inverted index entries: {index_rdd.count()}")
        
        # Load document lengths
        doc_stats_df = sqlContext.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table="doc_stats", keyspace="search_engine") \
            .load()
        
        doc_lengths = doc_stats_df.rdd.map(lambda row: (row.doc_id, row.doc_length)).collectAsMap()
        print(f"Document statistics loaded: {len(doc_lengths)} documents")
        
    except Exception as e:
        print(f"Error loading from Cassandra: {e}")
        sc.stop()
        return
    
    if index_rdd.isEmpty():
        print("\nNo matching documents found.")
        sc.stop()
        return
    
    # Broadcast values
    bc_N = sc.broadcast(N)
    bc_avgdl = sc.broadcast(avgdl)
    bc_k1 = sc.broadcast(K1)
    bc_b = sc.broadcast(B)
    bc_vocab = sc.broadcast(vocab_dict)
    bc_doc_lengths = sc.broadcast(doc_lengths)
    
    # Calculate IDF for each term
    idf_dict = {}
    for term in query_terms:
        df = bc_vocab.value.get(term, 0)
        if df > 0:
            idf_dict[term] = math.log((bc_N.value - df + 0.5) / (df + 0.5) + 1)
        else:
            idf_dict[term] = 0
    bc_idf = sc.broadcast(idf_dict)
    
    # Calculate BM25 scores using RDD operations
    print("Calculating BM25 scores...")

    # Map: (word, (doc_id, tf)) -> (doc_id, (word, tf, idf))
    scores_rdd = index_rdd \
        .filter(lambda x: bc_idf.value.get(x[0], 0) > 0) \
        .map(lambda x: (x[1][0], (x[0], x[1][1], bc_idf.value.get(x[0], 0)))) \
        .groupByKey() \
        .mapValues(list) \
        .map(lambda x: (x[0], calculate_score(x[1], bc_doc_lengths.value.get(x[0], bc_avgdl.value), bc_k1.value, bc_b.value, bc_avgdl.value)))
    
    # Get top 10
    top_docs = scores_rdd.sortBy(lambda x: x[1], ascending=False).take(10)
    
    # Get titles
    if top_docs:
        doc_ids = [d[0] for d in top_docs]
        titles_df = doc_stats_df.filter("doc_id IN ({})".format(','.join(["'{}'".format(d) for d in doc_ids])))
        titles = titles_df.rdd.map(lambda row: (row.doc_id, row.doc_title if hasattr(row, 'doc_title') else f"Doc_{row.doc_id}")).collectAsMap()
    
    # Display results
    print(f"TOP 10 RESULTS")

    if not top_docs:
        print("No results found.")
    else:
        for i, (doc_id, score) in enumerate(top_docs, 1):
            title = titles.get(doc_id, f"Document_{doc_id}")
            if len(title) > 80:
                title = title[:77] + "..."
            print(f"\n{i:2}. {title}")
            print(f"    Score: {score:.4f}")
            print(f"    ID: {doc_id}")
    
    print(f"Total documents scored: {scores_rdd.count()}")

    sc.stop()

def calculate_score(term_data, doc_length, k1, b, avgdl):
    """Calculate BM25 score for a document"""
    total = 0.0
    for word, tf, idf in term_data:
        numerator = tf * (k1 + 1)
        denominator = tf + k1 * (1 - b + b * (doc_length / avgdl))
        total += idf * (numerator / denominator)
    return total

if __name__ == "__main__":
    main()
