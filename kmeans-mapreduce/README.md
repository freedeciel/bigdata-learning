# K-means MapReduce: Save Cluster Assignments at EACH Iteration

This project runs on Hadoop 3.3.6 in pseudo-distributed mode. HDFS is used to store input data and results, while YARN executes MapReduce jobs.

## Source Code Structure

- `data-kmeans.txt`: 30 two-dimensional data points.
- `PointWritable.java`: Represents data points and aggregated point data exchanged between Map and Reduce.
- `KMapper.java`: Assigns each point to its nearest centroid to calculate cluster sums.
- `KCombiner.java`: Aggregates local coordinate sums and point counts.
- `KReducer.java`: Calculates the new centroid of each cluster.
- `KIterationPointsMapper.java`: Records which cluster each point belongs to in the current iteration.
- `KIterationPointsReducer.java`: Groups snapshots by Cluster ID for easier reading.
- `Main.java`: Controls the K-means iterations, saves snapshots for each iteration, and checks convergence.

## 1. Select Java 11

```bash
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
java -version
hadoop version
```

## 2. Build the Project

Run the following command from the `kmeans-mapreduce` directory:

```bash
mvn clean package
```

The generated JAR file will be located at:

```text
target/kmeans-mapreduce-1.0.0.jar
```

## 3. Upload the Data to HDFS

```bash
hdfs dfs -mkdir -p /k-input
hdfs dfs -put -f data-kmeans.txt /k-input/data-kmeans.txt
hdfs dfs -cat /k-input/data-kmeans.txt
```

## 4. Run K-means on HDFS + YARN

```bash
hadoop jar target/kmeans-mapreduce-1.0.0.jar \
  -Din=/k-input/data-kmeans.txt \
  -Dout=/k-output \
  -DhistoryOut=/kmeans-history \
  -Dresult=result.txt \
  -Dk=4 \
  -Dthresh=0.0001 \
  -Dmaxloop=50 \
  -DNumReduceTask=1
```

Parameter descriptions:

- `k=4`: Divides the data into 4 clusters.
- `thresh=0.0001`: Convergence threshold. The algorithm stops when the centroids no longer move significantly.
- `maxloop=50`: Maximum number of iterations.
- `NumReduceTask=1`: Uses one Reducer to calculate the centroids. This is suitable for a small dataset and makes the execution easier to follow.
- `historyOut=/kmeans-history`: Specifies the output directory for saving point and centroid snapshots from each iteration.

The project automatically deletes the previous `/k-output` and `/kmeans-history` directories before running again. The input directory is not deleted.

## 5. View Results from Each Iteration

For example, view the points assigned to clusters in iteration 1:

```bash
hdfs dfs -cat /kmeans-history/iteration-01/points/part-r-00000
```

View the new centroids after iteration 1:

```bash
hdfs dfs -cat /kmeans-history/iteration-01/centroids/part-r-00000
```

View the point assignments in iteration 2:

```bash
hdfs dfs -cat /kmeans-history/iteration-02/points/part-r-00000
```

List all completed iterations:

hdfs dfs -ls /kmeans-history

Each points/part-r-00000 file has the following format:

Cluster 0    25.0,79.0
Cluster 0    27.0,78.0
Cluster 1    67.0,51.0
...

These are the temporary cluster assignments for that specific iteration. Compare iteration-01/points with iteration-02/points to see which points have moved to different clusters.

6. View the Final Centroids

hdfs dfs -cat /k-output/result.txt

