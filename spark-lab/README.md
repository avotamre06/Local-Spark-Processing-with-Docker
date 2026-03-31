## Project Overview

This project uses Apache Spark to process a large e-commerce dataset.

## Dataset

The dataset is not included in the repository due to size.

To download it, run:

python download_data.py

## How to Run

docker compose up -d  
docker exec -it spark-master /opt/spark/bin/spark-submit /jobs/analysis.py  

## Observations

Spark DataFrame API was efficient for aggregations.

Spark SQL made queries easier to read.

Processing large datasets was fast and scalable.

## Output

Results were saved in Parquet format for efficient storage.
