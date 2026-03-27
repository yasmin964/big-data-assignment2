#!/usr/bin/env python3
import sys
import re

# Проверка что Python работает
sys.stderr.write("Mapper started\n")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    
    parts = line.split('\t')
    if len(parts) >= 3:
        doc_id = parts[0]
        text = parts[2].lower()
        
        # Токенизация
        words = re.findall(r'[a-z]+', text)
        
        # Считаем частоту
        word_count = {}
        for word in words:
            word_count[word] = word_count.get(word, 0) + 1
        
        # Выводим результат
        for word, tf in word_count.items():
            print(f"{word}\t{doc_id}:{tf}")
            sys.stdout.flush()

sys.stderr.write("Mapper finished\n")
