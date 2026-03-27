#!/bin/bash

echo "=== Starting Hadoop services ==="

# Установить переменные окружения
export HADOOP_HOME=/usr/local/hadoop
export SPARK_HOME=/usr/local/spark
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin

# Запустить SSH
service ssh start

# Форматировать NameNode если нужно
if [ ! -d "/opt/hadoop/data/nameNode/current" ]; then
    echo "Formatting NameNode..."
    hdfs namenode -format -force
fi

# Запустить HDFS
echo "Starting HDFS..."
$HADOOP_HOME/sbin/start-dfs.sh

# Запустить YARN
echo "Starting YARN..."
$HADOOP_HOME/sbin/start-yarn.sh

# Запустить History Server
echo "Starting History Server..."
mapred --daemon start historyserver

# Подождать пока все запустится
sleep 10

echo "=== Hadoop services started ==="
jps

echo ""
echo "=== Keeping container alive ==="
echo "Press Ctrl+C to stop, or keep running for services"
echo ""

# Держать контейнер живым
tail -f /dev/null
EOF