#!/usr/bin/env python3
"""Create inverted index from HDFS input data"""
import subprocess
import re
from collections import defaultdict

def read_hdfs(path):
    result = subprocess.run(['hdfs', 'dfs', '-cat', path], capture_output=True, text=True)
    return result.stdout

print("Reading input data...")
data = read_hdfs("/input/data")
lines = data.strip().split('\n')
print(f"Processing {len(lines)} documents...")

inverted_index = defaultdict(list)
doc_lengths = {}
total_docs = 0
total_words = 0

for line in lines:
    parts = line.split('\t')
    if len(parts) >= 3:
        doc_id = parts[0]
        text = parts[2].lower()
        
        words = re.findall(r'[a-z]+', text)
        word_count = len(words)
        
        doc_lengths[doc_id] = word_count
        total_docs += 1
        total_words += word_count
        
        word_freq = {}
        for word in words:
            word_freq[word] = word_freq.get(word, 0) + 1
        
        for word, tf in word_freq.items():
            inverted_index[word].append(f"{doc_id}:{tf}")

avg_length = total_words / total_docs if total_docs > 0 else 0

print("Saving inverted index...")
with open("/tmp/term_index.txt", "w") as f:
    for word, postings in inverted_index.items():
        f.write(f"{word}\t{','.join(postings)}\n")

print("Saving document statistics...")
with open("/tmp/doc_stats.txt", "w") as f:
    doc_stats = ','.join([f"{doc_id}:{length}" for doc_id, length in doc_lengths.items()])
    f.write(f"{total_docs}\t{avg_length}\t{doc_stats}")

# Upload to HDFS
print("Uploading to HDFS...")
subprocess.run("hdfs dfs -mkdir -p /indexer", shell=True)
subprocess.run("hdfs dfs -rm -r -f /indexer/term_index", shell=True)
subprocess.run("hdfs dfs -rm -r -f /indexer/doc_stats", shell=True)
subprocess.run("hdfs dfs -put -f /tmp/term_index.txt /indexer/term_index/", shell=True)
subprocess.run("hdfs dfs -put -f /tmp/doc_stats.txt /indexer/doc_stats/", shell=True)

print(f"\n Index built!")
print(f"   Total documents: {total_docs}")
print(f"   Unique words: {len(inverted_index)}")
print(f"   Index entries: {sum(len(v) for v in inverted_index.values())}")
