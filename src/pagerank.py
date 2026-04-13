import os
import sys
import re

# PySpark 3.x requires Java 8-17; Java 21+ removed Subject.getSubject() causing a runtime error.
# Fall back to Java 11 if JAVA_HOME isn't already pointing at a compatible version.
_JAVA11_HOME = "/opt/homebrew/Cellar/openjdk@11/11.0.30/libexec/openjdk.jdk/Contents/Home"
if "JAVA_HOME" not in os.environ and os.path.exists(_JAVA11_HOME):
    os.environ["JAVA_HOME"] = _JAVA11_HOME

from pyspark import SparkContext, SparkConf

DAMPING_FACTOR = 0.85
CONVERGENCE_THRESHOLD = 0.001
DEFAULT_ITERATIONS = 10


def parse_neighbors(line):
    """Parse a line 'src dst' into (src, dst) tuple."""
    parts = re.split(r'\s+', line.strip())
    return (parts[0], parts[1])


def compute_contributions(neighbors_rank_pair):
    """
    For each (neighbors_list, rank) pair, emit (neighbor, contribution).
    Contribution = current rank / number of outbound links.
    """
    neighbors, rank = neighbors_rank_pair
    n = len(neighbors)
    for neighbor in neighbors:
        yield (neighbor, rank / n)


def has_converged(old_ranks, new_ranks):
    """
    Check convergence: sum of absolute rank differences < threshold.
    Joins old and new ranks and computes delta.
    """
    delta = (
        old_ranks
        .join(new_ranks)
        .map(lambda x: abs(x[1][0] - x[1][1]))
        .sum()
    )
    return delta < CONVERGENCE_THRESHOLD


def run_pagerank(sc, input_path, num_iterations, check_convergence=False):
    """
    Main PageRank computation.

    Args:
        sc              : SparkContext
        input_path      : Path to edge list file
        num_iterations  : Max number of iterations
        check_convergence: If True, stop early when ranks converge

    Returns:
        RDD of (page, rank) sorted by rank descending
    """
    num_partitions = sc.defaultParallelism * 2

    # --- Build links RDD ---
    # (source_page -> [destination_pages])
    lines = sc.textFile(input_path)

    links = (
        lines
        .filter(lambda line: line.strip() and not line.strip().startswith('#'))
        .map(parse_neighbors)
        .distinct()                                   
        .groupByKey(numPartitions=num_partitions)    
        .mapValues(list)
        .partitionBy(num_partitions)                  
        .persist()                                     
    )

    # Collect all unique pages (include dangling nodes with no outlinks)
    all_pages = links.keys().union(
        links.values().flatMap(lambda neighbors: neighbors)
    ).distinct()

    num_pages = all_pages.count()

    # Initialize ranks: every page starts with rank 1.0 / num_pages
    ranks = (
        all_pages
        .map(lambda page: (page, 1.0 / num_pages))
        .partitionBy(num_partitions)
    )

    print(f"\n[PageRank] Total pages: {num_pages}")
    print(f"[PageRank] Running for up to {num_iterations} iterations...\n")

    # --- Iterative PageRank ---
    for iteration in range(num_iterations):
        old_ranks = ranks

        # Step 1: Join links with current ranks -> (page, ([neighbors], rank))
        # Hash partitioning ensures links and ranks co-locate -> NO extra shuffle here
        joined = links.join(ranks)  

        # Step 2: Compute contributions each page sends to its neighbors
        # OPTIMIZATION: mapPartitions processes partition-at-a-time
        contributions = joined.mapPartitions(
            lambda pairs: (
                contrib
                for _, (neighbors, rank) in pairs
                for contrib in compute_contributions((neighbors, rank))
            )
        ) 

        # Step 3: Sum contributions per page
        new_ranks = contributions.reduceByKey(
            lambda a, b: a + b,
            numPartitions=num_partitions
        )

        # Step 4: Apply damping factor
        base_rank = (1.0 - DAMPING_FACTOR) / num_pages
        ranks = new_ranks.mapValues(
            lambda contrib: base_rank + DAMPING_FACTOR * contrib
        )

        ranks = (
            all_pages
            .map(lambda p: (p, base_rank))
            .leftOuterJoin(ranks)
            .mapValues(lambda v: v[1] if v[1] is not None else v[0])
        )

        # Optional early stopping
        if check_convergence and has_converged(old_ranks, ranks):
            print(f"[PageRank] Converged after {iteration + 1} iterations.")
            break
        else:
            print(f"[PageRank] Iteration {iteration + 1} complete.")

    return ranks.sortBy(lambda x: -x[1])


def main():
    if len(sys.argv) < 2:
        print("Usage: pagerank.py <input_path> [num_iterations]")
        sys.exit(1)

    input_path = sys.argv[1]
    num_iterations = int(sys.argv[2]) if len(sys.argv) > 2 else DEFAULT_ITERATIONS

    conf = SparkConf().setAppName("PageRank-Optimized")
    sc = SparkContext(conf=conf)
    sc.setLogLevel("WARN")

    try:
        results = run_pagerank(sc, input_path, num_iterations)

        print("\n========== PageRank Results ==========")
        for page, rank in results.take(20):
            print(f"  Page {page:>10s}  →  {rank:.6f}")
        print("======================================\n")

        # results.saveAsTextFile("output/pagerank_results")

    finally:
        sc.stop()


if __name__ == "__main__":
    main()