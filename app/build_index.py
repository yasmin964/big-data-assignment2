#!/usr/bin/env python3
"""Build inverted index from HDFS input data"""
import subprocess
import re
from collections import defaultdict

def read_hdfs_file(path):
    try:
        result = subprocess.run(['hdfs', 'dfs', '-cat', path], capture_output=True, text=True, timeout=30)
        if result.returncode != 0:
            print(f"Error reading {path}: {result.stderr}")
            return ""
        return result.stdout
    except Exception as e:
        print(f"Exception: {e}")
        return ""

print("Reading input data from HDFS...")

# Read input data
data = read_hdfs_file("/input/data")
if not data:
    print("ERROR: No data found in /input/data")
    print("Please ensure data is loaded first")
    exit(1)

lines = data.strip().split('\n')
print(f"Loaded {len(lines)} documents")

# Process documents
print("Processing documents...")

inverted_index = defaultdict(list)
doc_lengths = {}
total_docs = 0
total_words = 0

for i, line in enumerate(lines):
    if not line.strip():
        continue
    
    parts = line.split('\t')
    if len(parts) >= 3:
        doc_id = parts[0].strip()
        doc_title = parts[1].strip()
        doc_text = parts[2].strip().lower()
        
        # Tokenize
        words = re.findall(r'[a-z]+', doc_text)
        word_count = len(words)
        
        doc_lengths[doc_id] = word_count
        total_docs += 1
        total_words += word_count
        
        # Count term frequency
        word_freq = {}
        for word in words:
            word_freq[word] = word_freq.get(word, 0) + 1
        
        # Add to inverted index
        for word, tf in word_freq.items():
            inverted_index[word].append(f"{doc_id}:{tf}")
    
    if (i + 1) % 100 == 0:
        print(f"  Processed {i + 1} documents...")

print(f"\nProcessed {total_docs} documents")
print(f"Unique words: {len(inverted_index)}")
print(f"Total index entries: {sum(len(v) for v in inverted_index.values())}")

# Calculate average length
avg_length = total_words / total_docs if total_docs > 0 else 0
print(f"Average document length: {avg_length:.2f}")

# Save inverted index to HDFS
print("Saving inverted index to HDFS...")

# Create temporary file
with open("/tmp/term_index.txt", "w") as f:
    for word, postings in sorted(inverted_index.items()):
        f.write(f"{word}\t{','.join(postings)}\n")

# Save document statistics
with open("/tmp/doc_stats.txt", "w") as f:
    doc_stats = ','.join([f"{doc_id}:{length}" for doc_id, length in doc_lengths.items()])
    f.write(f"{total_docs}\t{avg_length}\t{doc_stats}")

# Upload to HDFS
subprocess.run("hdfs dfs -mkdir -p /indexer", shell=True)
subprocess.run("hdfs dfs -rm -r -f /indexer/term_index", shell=True)
subprocess.run("hdfs dfs -rm -r -f /indexer/doc_stats", shell=True)
subprocess.run("hdfs dfs -put -f /tmp/term_index.txt /indexer/term_index/", shell=True)
subprocess.run("hdfs dfs -put -f /tmp/doc_stats.txt /indexer/doc_stats/", shell=True)

print(" Index saved to HDFS")

# Show sample
print("Sample from inverted index:")
for word in list(inverted_index.keys())[:10]:
    print(f"  {word}: {len(inverted_index[word])} documents")

print("Index built successfully!")
print(f"Total documents: {total_docs}")
print(f"Unique words: {len(inverted_index)}")
print(f"Index entries: {sum(len(v) for v in inverted_index.values())}")
