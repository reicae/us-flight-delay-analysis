# us-flight-delay-analysis
Predicting airline/airport delays and cancellations while checking if weather is a contributing factor. Using Apache Spark. 

## Question
Which airlines and airports have the worst flight delays and cancellation rates and how much does weather end up contributing to these delays. 

## Tech
- Apache Spark
- Docker
- Parquet
- Matplotlib
- Streamlit

## Architecture
1. **Ingestion:** Raw CSV loaded into PySpark
2. **Processing:** Data cleaning, aggregation, and advanced analytics (percentiles, correlations)
3. **Storage:** Output written to Parquet files
4. **Serving:** Streamlit dashboard with interactive filters
5. **Containerization:** Docker + Docker Compose

## How to run:

### 1. Download Dataset
Download https://www.kaggle.com/datasets/patrickzel/flight-delay-and-cancellation-dataset-2019-2023 'flights.csv' from Kaggle 

### 2. Run the pipeline (via Docker)
'''bash
docker-compose up --build

## Setup
'''bash
git clone https://github.com/reicae/us-flight-delay-analysis.git
cd us-flight-delay-analysis
python -m venv venv
source venv/bin/activate  
pip install -r requirements.txt
