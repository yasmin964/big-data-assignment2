#!/usr/bin/env python3
import sys

sys.stderr.write("Reducer2 started\n")

total_docs = 0
total_words = 0
doc_lengths = []

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    
    parts = line.split('\t')
    if len(parts) == 2:
        doc_id = parts[0]
        try:
            word_count = int(parts[1])
            total_docs += 1
            total_words += word_count
            doc_lengths.append(f"{doc_id}:{word_count}")
        except:
            continue

if total_docs > 0:
    avg_length = total_words / total_docs
    doc_stats = ','.join(doc_lengths)
    print(f"{total_docs}\t{avg_length}\t{doc_stats}")
    sys.stdout.flush()

sys.stderr.write(f"Reducer2 finished: {total_docs} docs\n")
