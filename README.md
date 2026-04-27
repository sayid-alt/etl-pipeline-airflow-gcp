# ETL Pipeline with Airflow and GCP

This project implements an end-to-end ETL (Extract, Transform, Load) pipeline using **Apache Airflow**, **Google Cloud Storage (GCS)**, and **BigQuery**. It processes global health data to create country-specific tables and reporting views.

## Overview

The pipeline automates the following steps:
1.  **Data Ingestion**: A local CSV file (`global_health_data.csv`) is uploaded to a GCS bucket.
2.  **Data Loading**: Airflow triggers a job to load the data from GCS into a staging table in BigQuery.
3.  **Data Transformation**: The data is partitioned into separate tables for specific countries (Indonesia, China, Japan, USA, UK, Russia, Nigeria).
4.  **Reporting**: Views are created for each country, filtering for records where vaccines/treatments are unavailable.

## Architecture

1.  **Storage**: Google Cloud Storage (Bucket: `bucket-global-health`)
2.  **Warehouse**: Google BigQuery (Datasets: `staging_dataset`, `transformed_dataset`, `reporting_dataset`)
3.  **Orchestration**: Apache Airflow
4.  **Data Source**: Global Health Data (CSV)

## Project Structure

```text
.
├── dataset/
│   └── global_health_data.csv      # Source dataset
├── full_dag.py                     # Main Airflow DAG definition
├── load_data_to_gcs_bucket.py      # Script to upload data to GCS
├── pyproject.toml                  # Project dependencies and configuration
└── README.md                       # Project documentation
```

## Prerequisites

-   Python 3.11+
-   Google Cloud Platform account with:
    -   GCS Bucket named `bucket-global-health`
    -   BigQuery Datasets: `staging_dataset`, `transformed_dataset`, `reporting_dataset`
-   Apache Airflow installed and configured.
-   GCP Connection (`google_cloud_default`) set up in Airflow.

## Setup & Installation

1.  **Clone the repository**:
    ```bash
    git clone <repository-url>
    cd tech-trapture
    ```

2.  **Install dependencies**:
    This project uses `uv` for dependency management.
    ```bash
    uv sync
    ```

3.  **Configure GCP Credentials**:
    Ensure your local environment or Airflow instance has the necessary permissions to access GCS and BigQuery.

## Usage

1.  **Upload Data to GCS**:
    Run the ingestion script to move the local dataset to your GCS bucket:
    ```bash
    python load_data_to_gcs_bucket.py
    ```

2.  **Deploy the DAG**:
    Copy `full_dag.py` to your Airflow `dags/` folder.

3.  **Run the Pipeline**:
    -   Open the Airflow UI.
    -   Enable the `load_transform_reporting` DAG.
    -   Trigger the DAG manually or wait for the scheduled run.

## Transformation Logic

-   **Staging**: Data is loaded as-is from CSV to `staging_dataset.global_health_data`.
-   **Transformation**: Tables are created in `transformed_dataset` for each country using:
    ```sql
    SELECT * FROM staging_dataset.global_health_data WHERE Country = '{country}';
    ```
-   **Reporting**: Views are created in `reporting_dataset` filtering for cases with no vaccine availability:
    ```sql
    SELECT year, disease_name, disease_category, prevalence_rate, incidence_rate
    FROM transformed_dataset.{country}_table
    WHERE `Availability of Vaccines Treatment` = False;
    ```
