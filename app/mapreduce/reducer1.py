#!/usr/bin/env python3
import sys

sys.stderr.write("Reducer started\n")

current_word = None
postings = []

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    
    parts = line.split('\t')
    if len(parts) != 2:
        continue
    
    word, posting = parts
    
    if current_word is None:
        current_word = word
    
    if word == current_word:
        postings.append(posting)
    else:
        if current_word and postings:
            print(f"{current_word}\t{','.join(postings)}")
            sys.stdout.flush()
        current_word = word
        postings = [posting]

if current_word and postings:
    print(f"{current_word}\t{','.join(postings)}")
    sys.stdout.flush()

sys.stderr.write("Reducer finished\n")
