Labeled Dataset
==============================

The labeled dataset of Exathlon was constituted by recording the repeated executions of 10 different Spark streaming applications on a 4-node cluster. Each of these applications processed user click streams coming from the WorldCup 1998 Website at a given input rate, formatted as `(user_id, timestamp, url)` tuples and replicated with a scale factor for long-running applications. Join data stored in HDFS was used by some applications, in the form of  `(page_rank - - url)` records.

To emulate a more realistic setting regarding resource competition, recorded and non-recorded applications were typically run concurrently in batches of 5 to 10. The code and additional details for the recorded applications can be found under <Link> and <Link>. 

The following figure shows an illustration of our setup, with the SQL-like equivalent of Application #5 as an example:

![Setup Illustration with Application #5 as Example](https://raw.githubusercontent.com/exathlonbenchmark/exathlon/master/img/run-configuration.png)

We define a _trace_ as the recording of a Spark streaming application run (2,283 features coming from Spark through its [Spark Monitoring and Instrumentation Interface](https://spark.apache.org/docs/latest/monitoring.html#metrics) and the [Operating System monitoring](http://nmon.sourceforge.net/) of each of the 4 cluster nodes), every second.

Traces are provided grouped by application, along with a ground-truth table under the following directory structure:

```
.
+-- app1
|	+-- *.csv
|   +-- ...
+-- app2
|   +-- *.csv
|-- ...
|-- app10
|	+-- *.csv
+-- ground_truth.csv		
```

## Trace Types

In total, Exathlon provides **93 traces**, lasting 7 hours on average. These are divided into **59 undisturbed traces**, that simply recorded the normal execution of their Spark streaming application, and **34 disturbed traces**, that recorded applications disturbed by events injected during known and labeled time intervals. 

### Disturbed Traces

The dataset contains 5 different types of disturbed traces:

* **6 Bursty Input (T1) Traces**

These traces contain normal data as well as "bursty input" (T1) anomalies, when the input rate of the data sender was temporarily increased by a given factor for a duration of 15-30 minutes.

**29 instances of "bursty input" (T1) anomalies** were injected across these 6 traces. 

* **7 Bursty Input Until Crash (T2) Traces**

These traces are typically shorter than the others. They each start with a normal period and end with a "bursty input until crash" (T2) anomaly, when the input rate of the data sender was increased by a given factor and maintained like this until the application crashed (marking the end of the recording). 

**7 instances of "bursty input until crash" (T2)** anomalies were injected across these 7 traces. 

* **4 Stalled Input (T3) Traces**

These traces contain normal data as well as "stalled input" (T3) anomalies, when the data sender stopped sending data for about 15 minutes. 

**6 instances of "stalled input" (T3) anomalies** were injected across these 4 traces. 

* **6 CPU Contention (T4) Traces**

These traces contain normal data as well as "CPU contention" (T4) anomalies, where a Python program consumed all the CPU cores available on a given node during a given period. 

**26 instances of "CPU contention" (T4)** anomalies were injected across these 6 traces.

* **11 Process Failure (T5) Traces**

Contrarily to other disturbed traces, these traces can contain normal data as well as two types of anomalies: "driver failure" (T5) anomalies, when the driver process of the application failed, causing it to restart, and "executor failure" (T6) anomalies, where a given executor process of the application failed. Depending on the executor failure instance, the executor may have been replaced or stayed down until either the application crash or the end of its recording. 

**9 instances of "driver failure" (T5)** anomalies and **10 instances of "executor failure" (T6)** anomalies were injected across these 11 traces.

> :information_source: Please refer to our paper for the motivation behind generating these specific types of events. 

#### Note - Unknown Anomalies

In some of the disturbed traces, a few abnormal patterns have been manually detected and labeled as **"unknown" (T7)** anomalies. We leave to the user the option of considering them or not. 

> :warning: To clarify the terminology used, Exathlon's dataset hence provides 6 types of anomalies/events (or 7, if including "unknown"), but 5 types of disturbed traces (driver failure (T5) and executor failure (T6) anomalies both occurring in process failure (T5) traces). 

## Trace File Format

Exathlon provides each trace as a CSV file in the following format:

```bash
<app_id>_<type_id>_<input_rate>_<trace_id>.csv
```

Where:

* `app_id` is the Spark streaming application id, from 1 to 10.
* `type_id` is the trace type id, 0 for undisturbed traces, from 1 to 5 for disturbed traces.
* `input_rate` is the (normal) input rate for the streaming records sent to the application. 
* `trace_id` is the unique identifier for the trace, from 1 to 93.

## Ground-Truth Table

Labels for the anomalies in the disturbed traces are provided in the form of a "ground truth table", where each row corresponds to an anomaly and columns are the following:

* `trace_name`, the name of the disturbed trace file containing the anomaly (without the file extension).
* `trace_type`, the type of the disturbed trace containing the anomaly (either `bursty_input`, `bursty_input_crash`, `stalled_input`, `cpu_contention`, or `process_failure`).
* `anomaly_type`, the type of anomaly (either `bursty_input`, `bursty_input_crash`, `stalled_input`, `cpu_contention`, `driver_failure`, `executor_failure` or `unknown`).
* `anomaly_details`, additional details regarding the anomaly. For now, this only applies to CPU contentions (either `no_application_impact`, `increased_processing_time` or `application_crash`), characterizing the actual impact the contention had on the running application. 
* `root_cause_start`, the start time of the anomaly's root cause (event injection).
* `root_cause_end`, the end time of the anomaly's root cause (event injection). 
* `extended_effect_end`, the (best-effort) end time of the extended effect the anomaly had on the application's scheduling delay, processing time or overall status depending on the anomaly type.  

For driver and executor failures, the start and end times of the root cause are the same, since the events were performed at given time instants. 

> :information_source: All times are provided as Unix timestamps. More details regarding how we set the end times for the extended effects can be found in our technical report.