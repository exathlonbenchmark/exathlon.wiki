Explainable Anomaly Detection Pipeline
==============================

The explainable anomaly detection pipeline of Exathlon is separated into multiple *packages*. Each package gathers *modules* that either relate to a common functionality or a main *pipeline step*. When relevant, we separate implementations that make sense for most input time series datasets from the ones that are more dataset-specific.

The pipeline can be run (or considered) in three different ways:

- **Explanation discovery (ED) only** - Model-free explanation of ground-truth labels.
- **Anomaly Detection (AD) only** - Anomaly detection without explanation.
- **Anomaly Detection + Explanation Discovery** - Anomaly detection followed by explanation discovery, enabling the explanation of the AD pipeline's predictions and/or prediction function. 

All these scenarios share the *data partitioning* and *data transformation* steps of the pipeline. 

We briefly introduce each package below, but please feel free to refer to the code's documentation for more details. 

## Packages Description

### `utils` - General-Purpose Utility Package

**General-purpose utility package, mainly handling paths and command-line arguments.**

- `utils.common` - Utility elements that are shared among all datasets supported by the pipeline.
- `utils.spark` - Spark-specific utility elements and metadata.

### `metrics` - Evaluation Package

**Anomaly detection and explanation discovery evaluation package**.

Gathers functions for evaluating anomaly detection and explanation discovery methods. AD methods can be evaluated in terms of the outlier scores or binary predictions they produce. 

Also defines the AD and ED metrics of the benchmark. 

### `visualization` - Visualization Helper Package

**Visualization helper package.**

Gathers various functions for visualizing the data and performance of models.

### `data` - Data Partitioning Package

**Pipeline step #1 - Constituting the pipeline's training and test sets**.

The output of this step is 2 lists of period `DataFrames`. Each period can be of any length and has an additional `Anomaly` column specifying whether a given record belongs to an anomaly or not. The training and test sets are saved as pickle files under `OUTPUTS_ROOT/data/interim`, along with their corresponding "information", holding any additional information we want to store about the set periods. 

* The training set will be used to model the data's normal behavior, and should hence be a list of normal/unlabeled periods.
* The test set will be used to assess the final performance of AD methods, and should hence be a list of periods containing both normal and anomalous data.

The `data.spark_manager` module implements the Spark-specific data loading, labeling and splitting strategy to constitute the datasets. 

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python data/make_datasets.py [args]
```

Either use the `-h` or `--help` options or see `utils.common` for a complete description of the relevant command-line arguments. See `utils.spark` for a complete description of the Spark-specific arguments and for the default argument values used for the Spark streaming data.

### `features` - Data Transformation Package

**Pipeline step #2 - Transforming the periods for data modeling.**

The main goal of this step is to constitute the final features that will be used for data modeling, but the periods can also be resampled to another sampling period to decrease the data resolution.

The `features.spark_alteration` module implements Spark-specific feature *alteration* functions (*i.e.* feature addition, deletion or transformation).

The output of this step is the transformed periods and labels, saved as `numpy` arrays under `OUTPUTS_ROOT/data/processed`. Any parametric model used for data transformation will be saved under `OUTPUTS_ROOT/models` (*e.g.*, PCA model, scaling model, etc.). 

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python features/build_features.py [args]
```

### `modeling` - Normality Modeling Package

**Pipeline step #3 - Modeling the normal behavior of data.**

Modeling the data's normal behavior is typically done by training a model to perform a specific *task* on normal data only. This model will then be expected to perform this task better for "normal" inputs (coming from or close to its training distribution) than for "anomalous" ones. The outlier score of a given record or subsequence (*i.e.*, *window*) can hence be derived from the error the model made on that record/window when performing its task.

In this pipeline step, we focus on the modeling task, independently from the way this task will be used for deriving the outlier scores (which is the focus of the next step).

The modeling step uses the pipeline's training periods, which should contain (mostly) normal data. In order to validate and test the model, we further split these training periods into training, validation and test *samples* using one of the strategies defined in `modeling.data_splitters`. 

Modeling tasks currently supported by the pipeline include record *forecasting* and window *reconstruction*, respectively covered in the `modeling.forecasting` and `modeling.reconstruction` subpackages.

The output of this step is the model trained on the training samples, along with its evaluation on the training, validation and test samples, both saved under `OUTPUTS_ROOT/models`.

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python modeling/train_model.py [args]
```

### `scoring` - Outlier Score Derivation Package

**Pipeline step #4 - Deriving record-wise outlier scores from a normality model.**

The outlier score of a given record can typically be derived from the error the normality model made on/around it. Outlier score derivation methods building on forecasting and reconstruction models are respectively grouped together in the `scoring.forecasting` and `scoring.reconstruction` subpackages. 

The output of this step is the evaluation of the scoring method's performance on the pipeline's test periods. This evaluation assesses the ability of the derived outlier scores to separate out normal and anomalous records. It is saved under `OUTPUTS_ROOT/models`.

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python scoring/train_scorer.py [args]
```

### `detection` - Threshold Selection Package

**Pipeline step #5 - Selecting an outlier score threshold to get record-wise binary predictions.**

For now, supported threshold selection is unsupervised and performed on the outlier scores assigned to the modeling's test samples (assumed mostly normal).

The output of this step is the selected outlier score threshold, along with the evaluation of the final binary predictions produced by the AD pipeline, both saved under `OUTPUTS_ROOT/models`.

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python detection/train_detector.py [args]
```

### `explanation` - Explanation Discovery Package

**Pipeline step #3 or #6 - Deriving explanations for the anomaly ranges.**

"Explanations" can either be derived for ground-truth labels or predictions produced by the AD pipeline.

For now, supported explanation discovery methods include "model-free" methods, trying to explain differences between sets of normal and anomalous records, independently from an AD model, and "model-dependent" methods, trying to explain specific predictions of an outlier score assignment function. 

The output of this step is the evaluation of the explanations produced by the ED method, saved under `OUTPUTS_ROOT/models`.

To run this pipeline step, call its main script from the `src` directory: 

```bash
(exathlon) python explanation/train_explainer.py [args]
```

## Running a Full Pipeline

To run a full pipeline with a specific set of arguments, call the following script from the `src` directory: 

```bash
(exathlon) python run_pipeline.py [args]
```

This will sequentially call each main script of the pipeline with its relevant command-line arguments.

## Reporting and Comparing Pipeline Results

To report and compare the results produced by different pipeline runs, call the following script from the `src` directory: 

```bash
(exathlon) python reporting/report_results.py [reporting_args]
```

The compared methods will be those specified in `reporting/methods.py`. 

Reports are saved under `OUTPUTS_ROOT/reports`.