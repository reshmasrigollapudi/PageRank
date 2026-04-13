PageRank with Apache Spark
A distributed implementation of the PageRank algorithm using Apache Spark, deployed on a 3-node cluster. The project focuses on optimizing Spark jobs by minimizing wide dependencies and reducing data shuffles across the cluster.

Overview
PageRank is Google's original algorithm for ranking web pages based on the importance of incoming links. This project implements PageRank from scratch using Apache Spark's RDD API and deploys it across a 3-node Spark cluster (1 master + 2 workers).

Key goals:

Implement the iterative PageRank computation using Spark RDDs
Optimize for distributed execution by reducing wide dependencies
Deploy and monitor the application on a real multi-node cluster
Algorithm
PageRank works on the principle:

A page is important if other important pages link to it.

Formula
PR(A) = (1 - d) + d * Σ (PR(T) / C(T))
d = damping factor (0.85) — probability a user keeps clicking links
PR(T) = PageRank of page T that links to A
C(T) = number of outbound links from page T
Convergence
The algorithm iterates until the sum of absolute rank differences across all pages falls below a threshold (0.001), or for a fixed number of iterations (default: 10).

Optimizations
1. reduceByKey instead of groupByKey
groupByKey sends all values across the network before aggregating.
reduceByKey performs local partial aggregation first, reducing shuffle size significantly.


Setup & Installation:

1. Prerequisites
Python 3.8+
Apache Spark 3.x
Java 8 or 11


2. Install Dependencies
pip install -r requirements.txt
Cluster Setup (3-node)
Node	Role
Node 1	Spark Master
Node 2	Worker
Node 3	Worker

Start the cluster:

bash
# On master node
$SPARK_HOME/sbin/start-master.sh

# On each worker node
$SPARK_HOME/sbin/start-worker.sh spark://<master-ip>:7077

Running the Application:
1. Local Mode
spark-submit src/pagerank.py data/sample_graph.txt 10

2. Cluster Mode
spark-submit \
  --master spark://<master-ip>:7077 \
  --executor-memory 2G \
  --total-executor-cores 4 \
  src/pagerank.py data/sample_graph.txt 10

Arguments:

data/sample_graph.txt — path to the input edge list file
10 — number of iterations
Monitor the job at: http://<master-ip>:4040

Input Format
A plain text file where each line represents a directed edge:

source_page  destination_page
Example (sample_graph.txt):

1 2
1 3
2 3
3 1
4 1

Sample Output
PageRank Results (after 10 iterations):
----------------------------------------
Page 3  →  1.4873
Page 1  →  1.3142
Page 2  →  0.8931
Page 4  →  0.1500

Technologies Used:
Technology	            Purpose
Apache Spark 3.x	    Distributed computation engine
Python (PySpark)	    Application language
RDD API	Low-level       Spark transformations
3-node Cluster	        Distributed deployment
Spark Web UI	        Job monitoring & DAG visualization

