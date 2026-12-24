# Batch 16 - Chunked Claims Processor

## Objective

Develop a memory-safe Python pipeline to process 250,000
pharmaceutical prescription claims using generator-based
chunked processing.

## Business Scenario

Large pharmaceutical claims files can cause excessive
memory consumption when loaded entirely into memory.
This project processes records in fixed-size chunks
and maintains compact running commercial aggregations.

## Technologies Used

- Python
- Pandas
- PostgreSQL
- SQLAlchemy
- ConfigParser
- Logging
- Tracemalloc
- CSV
- Git and GitHub

## Functional Components

### Part A
Configuration, logging, database initialization and
performance instrumentation.

### Part B
Generator-based CSV streaming using 10,000-row chunks.

### Part C
Data cleansing, rebate imputation, business-rule
validation and append-mode quarantine.

### Part D
Commercial revenue calculation, cross-chunk aggregation
and atomic database persistence.

### Part E
Record reconciliation, performance reporting and
version control submission.

## Execution Steps

1. Install dependencies using requirements.txt.
2. Copy settings.example.ini to settings.ini.
3. Configure PostgreSQL credentials.
4. Generate the sample dataset:

   python src/generate_sample_claims.py

5. Execute the processing pipeline:

   python src/chunked_claims_processor.py

## Expected Outputs

- 250,000 generated claims.
- 25 processed chunks.
- Quarantine CSV with rejection reasons.
- Maximum 20 aggregated database records.
- Balanced source and aggregation reconciliation.
- Execution duration and peak traced memory logs.

## Target Table

stg_claims_territory_summary

## Security

Database credentials, raw datasets, generated outputs
and application logs are excluded from version control.

## Author

Aakarshana R

Batch 16 - Agilisium Pre-Engagement Python Module
