# Open Alex Data Engineering Project

The aim of this repository is to begin to understand and implement data engineering principles to extract Open Alex data, transform and load it into a data warehouse. Further implementations currently underway

## What is done so far

1. Data Pipeline involved in ETL is complete
2. Dockerization of PGAdmin, and Postgres done with Docker Compose
3. Sucessful uploads are possible from extraction to loading to the Postgres database

## Things to complete

1. Improve generality to allow for any open alex dataset to be passed in (current implementation just used 1 csv and limited rows to save time in implementation)
2. Implement PySpark in the transform phase of ETL to speed up large scale processing and noramlization of database tables
3. If needed, use DBT to assist in creating and aggregating meaningful tables for dashboard
4. Create a dashboard to display data in a meanigful way for figurative stakeholders
