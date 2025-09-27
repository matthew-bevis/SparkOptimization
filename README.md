# Spark Optimization Exercise

## Overview
This project demonstrates how Spark query plans can be optimized for better performance.  
The task was to analyze the query plan of a PySpark job (`optimize.py`) and then rewrite it into a more efficient version (`optimized.py`).

We specifically looked at a query where we need to compute for each question, the number of answers per month, and then join this with the questions dataset.

---

## Problem in the Original Code
The original implementation (`optimize.py`) was functional, but not efficient:

- Unnecessary columns were carried through the pipeline (no column pruning).  
- Shuffles were more expensive because data wasn’t repartitioned or broadcast.  
- A global sort was performed at the end, which is costly.  
- No caching, so intermediate results could be recomputed if reused.

As a result, execution time was longer and the physical plan showed redundant operations.

---

## Optimizations Applied
The optimized version (`optimized.py`) improves performance by:

1. Column pruning - only select the columns needed (`question_id`, `creation_date`, `title`).  
2. Broadcast join - Spark automatically chose a broadcast join for the small questions dataset, reducing shuffle.  
3. Repartitioning - repartition on `question_id` to make the join more efficient.  
4. Caching - cached the aggregated answers dataset to avoid recomputation.  
5. Reduced sort cost - one final sort with range partitioning instead of multiple smaller sorts.  

---

## Performance Comparison
- Aggregation time 
  - Before: ~6.7 sec  
  - After: ~5.3 sec  

- Join time  
  - Before: ~2.9 sec  
  - After: ~2.4 sec  

The optimized plan clearly reduces shuffle and takes advantage of broadcast joins.

---

## How to Run
1. Ensure Spark is installed and configured (`spark-submit` available).  
2. Clone this repository and navigate into the project folder.  
3. Run the original job:
   ```bash
   spark-submit optimize.py
   ```
4. Run the optimized job
   ```bash
   spark-submit optimize.py
   ```

---

## Key Takeaways

 - Spark optimizations often come from pruning data early and reducing shuffles.

 - Broadcast joins are powerful when one side of the join is small.

 - Looking at the physical plan (explain(True)) is crucial to understand performance bottlenecks.