#!/usr/bin/env python3
import sys

sys.stderr.write("Mapper2 started\n")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    
    parts = line.split('\t')
    if len(parts) >= 3:
        doc_id = parts[0]
        text = parts[2]
        
        words = text.split()
        word_count = len(words)
        
        print(f"{doc_id}\t{word_count}")
        sys.stdout.flush()

sys.stderr.write("Mapper2 finished\n")
