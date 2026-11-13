# Reflection: Assignment 5 (Spark windows and Parquet)


**1. CSV vs Parquet.** What were the sizes of `sales` as CSV and as Parquet on your machine? Name two reasons Parquet is smaller and one reason it is faster for a query that needs only `price`.

On my machine, the CSV file was 20.82 MB, and the Parquet file was 10.40 MB. This means Parquet was about 50% smaller than CSV. Parquet uses compression and stores data by columns, which saves space. It is also faster when I only need the price column because Spark does not need to read all the other columns.

**2. Tidy write.** How many files did `write_silver` produce, and how many did it produce when you removed `repartition`? Explain the difference in terms of memory partitions and folders on disk.

My write_silver function created 24 monthly folders, with one Parquet file in each folder. So, there were 24 Parquet files in total. I used repartition("year_month") before writing the data. This helps Spark organise the data by month. Without repartition, the number of files can be different because Spark uses the partitions that already exist in memory.


**3. Window design.** For `latest_order_per_customer`, what would change in the output if you removed the `order_id` tie-break? Did it change on your data? How did you find out?

For latest_order_per_customer, I used row_number() to find the latest order for each customer. I sorted by purchase time and used order_id as a second sorting column. This is important because two orders can have the same purchase time. Without order_id, Spark might choose a different order when there is a tie. Adding it makes the result more reliable.

**4. Rank functions.** In `top3_products_per_category`, how many rows do you get with `dense_rank` ordered by revenue only, compared with `row_number`? Which would you choose for a dashboard and why?

With row_number(), I got 213 rows. With dense_rank(), I got 215 rows. This happened because dense_rank() includes products with the same revenue, so some categories can have more than three products. I would use row_number() for a dashboard because I want to show exactly three products in each category.

**5. The one-partition trap.** What warning did Spark print when you removed `partitionBy` from a window? What did the Stage page in the Spark UI show (number of tasks), and what would happen at 100 GB?

When I removed partitionBy from the window, Spark showed a warning that all the data would be moved into one partition. This means Spark cannot share the work across multiple tasks, and the calculation can become much slower. If the data was 100 GB, it could take a very long time and might also cause memory problems.

**6. Pruning.** Paste the `PartitionFilters` line from `plan_text(...)` for the month read and for the version that filters on `purchase_ts` instead. What is the difference, and why does it matter?

For the month filter, the PartitionFilters line was:
PartitionFilters: [isnotnull(year_month#231), (year_month#231 = 2018-03)]

For the filter using date_format(purchase_ts, "yyyy-MM"), it was:
PartitionFilters: []

The first filter uses the year_month column, so Spark can read only the folder for the month I need. The second filter uses purchase_ts, so Spark cannot use the month folders in the same way. This is important because reading fewer folders saves time. My March 2018 query returned 8,217 rows.

**7. UDF.** Built-in vs UDF timings on your machine, and the ratio. Would you ever ship the UDF? Name one case where a UDF is unavoidable.

I tested the built-in function and the Python UDF three times. These were my results:
| Run           | Built-in | Python UDF | UDF slowdown |
|---------------|---------:|-----------:|-------------:|
| 1             | 0.09 s   | 0.54 s     | 6.0x         |
| 2             | 0.09 s   | 0.53 s     | 5.9x         |
| 3             | 0.09 s   | 0.49 s     | 5.4x         |
| **Average**   | **0.09 s** | **0.52 s** | **5.8x**   |

The average built-in time was 0.09 seconds, and the average UDF time was about 0.52 seconds. This means the UDF was about 5.8 times slower. It was slower than the built-in function, but not 10 times slower as the old textbook rule says. I would normally use built-in Spark functions because they are faster. I would use a UDF only when I need to do something that built-in functions cannot easily do, such as using a special Python library for text processing.

**8. Over-partitioning.** How many folders and files did `partitionBy("seller_id")` create, and how large was the average file? Why is that a problem for the next job that reads it?

For my experiment using partitionBy("seller_id"):
- Number of folders: 3095
- Number of files: 8931
- Average file size: 0.004
Partitioning by seller creates many folders and small files because there are many different sellers. This can cause problems for the next job because Spark has to find and open many files. It can make reading the data slower. This problem is called the small-files problem.

**9. What surprised you,** and one thing you would still like to understand better.
