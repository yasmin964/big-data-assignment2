#!/usr/bin/env python3
"""
BM25 Search Engine - Direct Cassandra access
"""
import sys
import re
import math
from cassandra.cluster import Cluster

K1 = 1.2
B = 0.75

def tokenize(text):
    return re.findall(r'[a-z]+', text.lower())

def main():
    if len(sys.argv) < 2:
        sys.exit(1)
    
    query = ' '.join(sys.argv[1:])
    print(f"QUERY: {query}")

    query_terms = list(set(tokenize(query)))
    print(f"Query terms: {query_terms}")
    
    if not query_terms:
        print("No valid terms")
        return
    
    # Connect to Cassandra
    print("\nConnecting to Cassandra...")
    cluster = Cluster(['cassandra-server'])
    session = cluster.connect('search_engine')
    
    # Get global stats
    rows = session.execute("SELECT stat_name, stat_value FROM global_stats")
    stats = {row.stat_name: float(row.stat_value) for row in rows}
    N = stats.get('total_docs', 0)
    avgdl = stats.get('avg_doc_length', 0)
    print(f"Total documents: {N}")
    print(f"Average document length: {avgdl:.2f}")
    
    # Get document frequencies
    print("\nGetting document frequencies...")
    vocab = {}
    for term in query_terms:
        row = session.execute("SELECT document_frequency FROM vocabulary WHERE word = %s", (term,))
        if row.one():
            vocab[term] = row.one().document_frequency
            print(f"  '{term}': df = {vocab[term]}")
    
    if not vocab:
        print("No matching terms found")
        cluster.shutdown()
        return
    
    # Get inverted index
    print("\nGetting inverted index...")
    postings = {}
    for term in vocab.keys():
        rows = session.execute("SELECT doc_id, term_frequency FROM inverted_index WHERE word = %s", (term,))
        postings[term] = [(row.doc_id, row.term_frequency) for row in rows]
        print(f"  '{term}': {len(postings[term])} documents")
    
    # Get document lengths
    all_doc_ids = set()
    for term in postings:
        for doc_id, _ in postings[term]:
            all_doc_ids.add(doc_id)
    
    print(f"\nGetting {len(all_doc_ids)} document lengths...")
    doc_lengths = {}
    for doc_id in all_doc_ids:
        row = session.execute("SELECT doc_length FROM doc_stats WHERE doc_id = %s", (doc_id,))
        if row.one():
            doc_lengths[doc_id] = row.one().doc_length
    
    # Calculate BM25
    print("\nCalculating BM25 scores...")
    scores = {}
    
    for term, df in vocab.items():
        idf = math.log((N - df + 0.5) / (df + 0.5) + 1)
        for doc_id, tf in postings[term]:
            doc_len = doc_lengths.get(doc_id, avgdl)
            numerator = tf * (K1 + 1)
            denominator = tf + K1 * (1 - B + B * (doc_len / avgdl))
            score = idf * (numerator / denominator)
            scores[doc_id] = scores.get(doc_id, 0) + score
    
    # Get top 10
    top10 = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:10]
    
    # Display results
    print("TOP 10 RESULTS")

    if not top10:
        print("No results found.")
    else:
        for i, (doc_id, score) in enumerate(top10, 1):
            # Try to get title, if not available use doc_id
            try:
                row = session.execute("SELECT doc_title FROM doc_stats WHERE doc_id = %s", (doc_id,))
                title = row.one().doc_title if row.one() else f"Document_{doc_id}"
            except:
                title = f"Document_{doc_id}"
            
            if title and len(title) > 80:
                title = title[:77] + "..."
            
            print(f"\n{i:2}. {title}")
            print(f"    Score: {score:.4f}")
            print(f"    ID: {doc_id}")
    
    print(f"\nTotal documents scored: {len(scores)}")

    cluster.shutdown()

if __name__ == "__main__":
    main()
