# Stream Processing Applications

The 10 stream processing applications we used all analyzed user click streams from the WorldCup 1998 website (replicated with a scale factor for the long-running applications).

* The streaming records were sent formatted as `(user_id - - timestamp - - url)`. This data is sometimes referred to as `UserClicks` in the applications code.
* An HDFS-stored dataset called `PageRanks`, containing records formatted as `(page_rank - - url)` was also available for the applications to perform joins.

## Short Applications Description

We shortly describe each application below (these descriptions can also be found in their code documentation, <Link>).

### Application 1

Counts the number of clicks for each user within the last batch.

**SQL-like equivalent:**

```sql
SELECT userId, COUNT(userId)
FROM UserClicks
GROUP BY userId;
```

**Additional information**: 

Results are saved to HDFS for the first batch only.

### Application 2

Selects URLs visited more than 1,000 times from the start of the application.

**SQL-like equivalent:**

```sql
SELECT url, COUNT(url) as count
FROM UserClicks
GROUP BY url
HAVING count > 1000;
```

**Additional information**: 

Results are saved to HDFS for the first batch only.

### Application 3

Selects URLs visited more than 1,000 times within a 30-second sliding window.

**SQL-like equivalent:**

```sql
SELECT url, COUNT(url) as count
FROM UserClicks [RANGE 30s SLIDE 20s]
GROUP BY URL
HAVING count > 1000;
```

**Additional information**: 

Results are saved to HDFS for the first batch only.

### Application 4

Groups information by user within a 30-second sliding window.

**SQL-like equivalent:**

```sql
SELECT userId
FROM UserClicks [RANGE 30s]
GROUP BY userId;
```

**Additional information**: 

Results are saved to HDFS for the first batch only.

### Application 5

Computes the sum of ranks for the URLs visited by each user within a 30-second sliding window.

**SQL-like equivalent:**

```sql
SELECT userId, SUM(pageRank)
FROM PageRanks, UserClicks [RANGE 30s]
WHERE PageRanks.url = UserClicks.url
GROUP BY userId;
```

**Additional information**: 

Results are saved to HDFS for the first batch only.

### Application 6

Performs the same operation as application 5, except that all results are saved to HDFS.

### Application 7

Performs the same operation as application 4, except for the addition of a "CPU pressure" to simulate a user-defined function (here a computation of pi) when processing batches.

### Application 8

Selects users that have performed more than 300 clicks within a 10-second jumping window.

**SQL-like equivalent:**

```sql
SELECT userId, COUNT(userId) as count
FROM UserClicks [RANGE 10 SLIDE 10]
GROUP BY userId
HAVING count > 300;
```

**Additional information**: 

All results are saved to HDFS.

### Application 9

Groups information by user within a 10-second jumping window.

**SQL-like equivalent:**

```sql
SELECT userId
FROM UserClicks [RANGE 10 SLIDE 10]
GROUP BY userId;
```

**Additional information**: 

Apart from the windowing parameters, this application differs from 4 and 7 in saving all the results to HDFS, and from 7 in not including the additional CPU pressure.

### Application 10

Selects URLs visited more than 500 times within a 10-second jumping window.

**SQL-like equivalent:**

```sql
SELECT url, COUNT(url) as count
FROM UserClicks [RANGE 10 SLIDE 10]
GROUP BY url
HAVING count > 500;
```

**Additional information**: 

All results are saved to HDFS.