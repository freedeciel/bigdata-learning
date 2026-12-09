#!/bin/bash
set -e

HADOOP_VERSION=3.3.6
JAVA_DIR=/usr/lib/jvm/java-11-openjdk-amd64

# 1. Java 11
if [ ! -d "$JAVA_DIR" ]; then
  echo ">> Installing Java 11..."
  sudo apt update
  sudo apt install -y openjdk-11-jdk
else
  echo ">> Java 11 already installed, skip."
fi

# 2. Hadoop
if [ ! -d /opt/hadoop ]; then
  echo ">> Downloading Hadoop $HADOOP_VERSION..."
  cd ~
  wget -4 --timeout=20 --tries=3 https://mirrors.tuna.tsinghua.edu.cn/apache/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz \
    || wget -4 --timeout=20 --tries=3 https://archive.apache.org/dist/hadoop/common/hadoop-$HADOOP_VERSION/hadoop-$HADOOP_VERSION.tar.gz
  tar -xzf hadoop-$HADOOP_VERSION.tar.gz
  sudo mv hadoop-$HADOOP_VERSION /opt/hadoop
  rm hadoop-$HADOOP_VERSION.tar.gz
else
  echo ">> Hadoop already installed, skip."
fi

# 3. Environment variables
if ! grep -q "HADOOP_HOME" ~/.bashrc; then
  echo ">> Setting environment variables..."
  echo "export JAVA_HOME=$JAVA_DIR" >> ~/.bashrc
  echo "export HADOOP_HOME=/opt/hadoop" >> ~/.bashrc
  echo 'export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin' >> ~/.bashrc
fi

if ! grep -q "^export JAVA_HOME" /opt/hadoop/etc/hadoop/hadoop-env.sh; then
  echo "export JAVA_HOME=$JAVA_DIR" | sudo tee -a /opt/hadoop/etc/hadoop/hadoop-env.sh > /dev/null
fi

echo ">> Done! Now run: source ~/.bashrc && hadoop version"
