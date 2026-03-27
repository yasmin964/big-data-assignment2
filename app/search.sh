#!/bin/bash
# search.sh - Run BM25 search

if [ $# -eq 0 ]; then
    echo "Usage: ./search.sh 'your search query'"
    echo "Example: ./search.sh 'dogs and cats'"
    exit 1
fi

python3 /app/search.py "$@"
