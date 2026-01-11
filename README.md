# RNMP-hw3

This project implements an offline and online machine learning pipeline using **Apache Spark** and **Kafka** for diabetes prediction.

## Project Structure

### Data
- `diabetes_dataset/` – original dataset files  
- `split_dataset.ipynb` – splits the dataset into offline and online subsets  
- `offline.csv` – data used for offline training  
- `online.csv` – data used for streaming simulation  

### Offline Training
- `hw3-offline.ipynb` – preprocessing, model training, evaluation, and model selection  
- `models/` – saved Spark ML Pipeline (preprocessing + best model)  

### Online / Streaming
- `hw3-online-test-notebook.ipynb` – testing Kafka and model inference  
- `online-enricher.py` – Spark Structured Streaming application that reads from Kafka topic, applies the trained model, and writes enriched data  
- `checkpoint_health/` – Spark checkpoint directory

### Kafka Components
- `producer.py` – sends records from `online.csv` to the `health_data` topic  
- `consumer.py` – reads and prints enriched records from `health_data_predicted`  

### Other
- `requirements.txt` – Python dependencies  
- `metadata/HW3-documentation.pdf` – project documentation  

--- 

**Andrea Stevanoska (226001)**.