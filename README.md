# atto-de-task

## Run Dagster locally

Run these commands from the project root. First, install the locked dependencies
and the project itself:

```bash
uv sync
```

List the available Dagster definitions:

```bash
uv run dg list defs
```

Materialize the transaction ingestion asset and run its asset checks:

```bash
uv run dg launch --assets clean_transactions
```

To run another asset selection or a job locally and in-process:

```bash
uv run dg launch --assets <asset-selection>
uv run dg launch --job <job-name>
```

### Run the customer transaction features job

Run the ingestion asset, its checks, and all downstream transformation and
visualisation assets with:

```bash
uv run dg launch --job customer_txn_features_job
```

After a successful run, find the generated outputs relative to the project root:

- `data/clean_transactions.csv` — cleaned transaction data
- `artifacts/training_set.csv` — customer-level features merged with labels
- `data/avg_amount_distribution.png` — exact average amount per customer
- `data/avg_amount_histogram.png` — average transaction amount histogram
- `data/balance_distribution.png` — exact balance per customer
- `data/balance_histogram.png` — customer balance histogram

The charts are also embedded in the visualisation assets' materialization
metadata and can be viewed in the Dagster web UI.

To launch the local Dagster web UI and daemon instead:

```bash
uv run dg dev
```
 Then navigate to the Jobs tab. Select customer_txn_features_job and click Materialize all. Then navigate to Runs and select the latest one to see the progress.

## Run the prediction API

Ensure `artifacts/model.joblib` exists, then start the FastAPI server from the
project root:

```bash
uv run uvicorn atto_de_task.api.app:app --reload
```

The server listens on `http://127.0.0.1:8000`. In another terminal, submit a
customer feature payload to `/predict`:

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H "Content-Type: application/json" \
  -d '{
    "txn_count": 3,
    "total_debit": -65.98,
    "total_credit": 2500.0,
    "avg_amount": 811.34,
    "kw_rent": 0,
    "kw_netflix": 1,
    "kw_tesco": 1,
    "kw_salary": 1,
    "kw_bonus": 0
  }'
```

The endpoint returns a default probability and binary prediction:

```json
{
  "probability": 0.42,
  "prediction": 0
}
```

The exact probability depends on the model. Interactive API documentation is
available at `http://127.0.0.1:8000/docs` while the server is running.

### Predict every customer in the training set

With the FastAPI server running, open another terminal and run this command
from the project root:

```bash
uv run python scripts/predict_training_set.py
```

The script reads `artifacts/training_set.csv`, sends each customer row to the
local `/predict` endpoint, and prints one JSON result per `customer_id`.

I created a small pipeline for the ingestion and transformation steps. During ingest, the transactions.csv file is loaded and the description is cleaned according to instructions. Because I used Dagster as the orchestrator I also added some data checks that would alert us if anything was wrong with the data and block the pipeline from continuing. In the transformation step, the customer features are created by doing aggregations on the cleaned transactions. Finally, data visualisations are generated as .png files in the final stage. These can also be viewed directly in the Dagster console in the asset metadata.

In production, the ingest stage would need to mitigate for the following:
1. duplicate transaction_id values in the same batch - are these transactions invalid or do we deduplicate and keep one of them?
2. null/empty descriptions - are these valid transactions?
3. if any of the other columns have null values e.g. txn_type, amount are these still valid and do we include them in our aggregations?
4. depending on the average sizes of transaction files we need to consider how to load the file (read it all in memory or read in chunks) and what resources the host VM will require (cpu and memory)

The transactions are aggregated per customer id so that we can generate insights into each customer's spending history and habits. 
I've added the following additional features: balance, min_debit, avg_debit, max_credit, recurring_rent and renamed and expanded the keywords for the kw_* features found in data_prep/prepare_data.py.
We could also add data checks at this stage, but for this task I'm assuming the data is fine.

In practice, choosing the right features is its own task and requires trial and error. Having a training set and a testing set from real data of customers that defaulted or didn't is crucial for the creation of a machine learning model that can then make accurate predictions on new data. The model can be trained with various combinations of features. The combination that yields the highest (and acceptable) accuracy on the testing set should be chosen.

Data visualisations are very helpful in understanding the data, especially when the dataset is huge.

1. What part of the exercise did you find most challenging, and why?
The most challenging part was thinking about how to implement the data visualisations because that is an area I have the least experience with. I'm also not sure if the features I came up would be useful to the model or not without retraining it.

2. What tradeoffs did you make? (e.g., speed vs. accuracy, simplicity vs. completeness)
For simplicity, I'm reading the full transactions file in memory, but that may not be the best in a real scenario due to size of file. I'm also failing the entire pipeline if the transaction data checks fail. But in reality, we might prefer to discard bad rows instead of failing the entire thing.
I've kept the kw column names the same as the model expects them but some of them could be given more general names e.g. kw_tesco -> kw_grocery; kw_payroll -> has_salary or has_income, etc

3.Assume this needs to run in production with these constraints:
- Cloud provider: Azure
- Budget: £500/month
- Latency requirement: <100ms per prediction
- Expected traffic: 1000 predictions/hour initially
What would you improve or change first?

I'm assuming the service would work like this: 
1. user uploads a file with a customer's transations
2. our service picks up the file, kicks of a data pipeline to process the input and generate the aggregate features
3. send request with features to the model for prediction
4. the prediction is returned to the user

Depending on the average input file size, I would rething the way we load the data into memory. Ideally, the ETL pipeline would be able to run with a moderate amount of cpu and RAM so we can save on compute costs.
To reduce latency, we could have the data operations run on the same machine as the inference model, but that would create a single point of failure and make the service more difficult to maintain and debug. Ideally the model would be deployed separately and called by the data pipeline which then outputs the results to the user. To handle a lot of traffic, each component of this workflow must be able to autoscale. Should also implement retries as long as the pipeline is idempotent.

4.How would you deploy the FastAPI service and make the model artifact available?
I would containerize the service and deploy the Docker container on a serverless platform such as Azure Container Apps with autoscaling enabled.

5.If transaction volume jumped from thousands to millions per day, how would you rethink Part 1?
I would make sure to process the data in chunks rather than all at once.

6.What metrics would you track in production and why? What could go wrong with this model in
production?
Metrics to track:
- number of requests per hour
- input file sizes
- input transaction counts
- malformed data occurrences
- error rate
- cpu usage
- RAM usage
- response times
- request tracing

These metrics would help me see if there are any bottlenecks in production services, monitor the inputs and predict any changes in volume and identify data quality issues.

What could go wrong:
- unexpected values in input data
- input data is too big and the service either breaks or takes a long time to return a response
- the model training was skewed or biased and it makes bad predictions on real data
- if the service is deployed in a single region, users from other areas will have longer response times

7.If you used AI tools such as ChatGPT, Claude, Copilot, or any other tools:
- Where and how did you use them? (e.g., boilerplate code, debugging, syntax help)
- How did they help or hinder your process?

I used OpenAI's Codex as my code assistant. I got it to install the skills in .agents/skills and then scaffold the assets based on a set of requirements I came up with. I did this once per stage: ingestion, transformation, visualisation and prediction script. I checked the generated code at each stage and tweaked it as I saw fit.
Overall, it offered a boost in productivity as it put my thoughts into code faster than I could so I then had more time to think about how to improve the implementation and add more features.
