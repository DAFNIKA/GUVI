# Business Reputation & Insights Analyzer (Google Maps Reviews + LLMs)

An AI-powered analytics platform that ingests Google Maps business reviews (CSV/JSON or built-in sample data), preprocesses unstructured feedback, classifies sentiment, extracts recurring positive and negative themes, benchmarks nearby competitors, and generates actionable operational recommendations in an interactive **Streamlit** dashboard.

---

## Key Features

- **Flexible Review Ingestion & Preprocessing (`src/preprocessing.py`)**:
  - Built-in multi-business sample dataset (`data/sample_reviews.csv`) and SerpAPI JSON template (`data/sample_reviews_serpapi.json`).
  - Supports uploading tabular CSV/JSON files (`user`, `rating`, `date`, `review_text`, optional `business_name`) as well as SerpAPI `google_maps_reviews` JSON exports.
  - Cleans HTML/URLs, normalizes whitespace, parses ISO and relative dates (`"2 weeks ago"`), validates star ratings, and deduplicates records.
- **Hybrid NLP & LLM Sentiment Analysis (`src/sentiment.py`)**:
  - **Local Semantic + Hybrid (Default / Offline-Ready)**: Uses Hugging Face `sentence-transformers/all-MiniLM-L6-v2` embeddings blended with negation-aware lexicon calibration.
  - **Hugging Face Transformers Pipeline**: Configurable Hugging Face `sentiment-analysis` model (e.g., `cardiffnlp/twitter-roberta-base-sentiment-latest`).
  - **Optional OpenAI LLM**: Batch JSON classification via `gpt-4o-mini` / `gpt-4o` when an API key is supplied.
- **Thematic Categorization (`src/topics.py`)**:
  - Clause-aware extraction across 6 core retail/service categories (`Staff & Hospitality`, `Service Speed & Wait Time`, `Food & Beverage Quality`, `Ambience & Seating`, `Cleanliness & Hygiene`, `Pricing & Value`).
  - Surfaces the **Top 5 recurring positive themes** and **Top 5 recurring negative themes** with representative customer quotes.
- **Weekly/Monthly Insights & Recommendations (`src/llm_insights.py`, `src/prompts.py`)**:
  - Generates weekly/monthly customer feedback summaries.
  - Produces operational improvement tips, trend-based recommendations, and competitor comparison highlights using prompt-engineered templates (with optional OpenAI enhancement).
- **Langflow Flow Design (`langflow/reputation_analyzer_flow.json`)**:
  - Importable Langflow graph chaining review inputs, sentiment/topic prompts, and executive recommendation generation.
- **Evaluation & Class Imbalance Monitoring (`src/evaluation.py`)**:
  - Reports overall and chronological unseen-holdout (latest 30%) accuracy, macro-F1, confusion matrix, processing latency (`ms/review`), and class imbalance warnings.

---

## Project Structure

```text
├── app.py                              # Streamlit dashboard application
├── requirements.txt                    # Python dependencies
├── README.md                           # Documentation & usage instructions
├── data/
│   ├── sample_reviews.csv              # Multi-business sample reviews dataset
│   └── sample_reviews_serpapi.json     # Sample SerpAPI JSON schema dataset
├── langflow/
│   └── reputation_analyzer_flow.json   # Importable Langflow pipeline design
├── src/
│   ├── __init__.py
│   ├── preprocessing.py                # Ingestion, cleaning, date parsing, exports
│   ├── sentiment.py                    # HF embeddings, HF pipelines, & OpenAI backends
│   ├── topics.py                       # Clause-aware thematic extraction & aspect matrix
│   ├── prompts.py                      # Structured LLM prompt templates
│   ├── llm_insights.py                 # Period summaries, benchmarks, & recommendations
│   ├── evaluation.py                   # Unseen split evaluation & class imbalance monitor
│   └── pipeline.py                     # End-to-end orchestration & timing metrics
└── tests/
    └── test_pipeline.py                # Unit and integration tests (pytest)
```

---

## Quickstart

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Run the Streamlit Dashboard

```bash
streamlit run app.py
```

Open the local URL displayed in your terminal (typically `http://localhost:8501`).

### 3. Using the Dashboard

1. **Choose Data Source** in the sidebar: use the **Built-in Sample Dataset** (*Brew & Bean Bistro* + competitors *Urban Roast Cafe* and *The Daily Grind*) or upload your own `.csv` / `.json` review file.
2. **Select NLP Backend**: run locally with **Local Semantic + Hybrid**, test any **Hugging Face Transformers Pipeline**, or enter an **OpenAI API Key** for GPT-powered summaries and recommendations.
3. **Explore Tabs**:
   - **Sentiment Trends**: Monthly/weekly sentiment stacked bars, sentiment split donut, and star rating trajectory.
   - **Themes & Summaries**: Top 5 positive/negative themes with quotes and periodic executive summaries.
   - **Recommendations & Flow**: Operational tips, trend-driven actions, competitor takeaways, downloadable Markdown report, and Langflow inspection.
   - **Competitive Benchmark**: Cross-business rating comparison and aspect-level net sentiment chart.
   - **Evaluation & Data**: Unseen holdout accuracy/macro-F1, confusion matrix, class imbalance monitor, and CSV/JSON export.

---

## Running Tests & Linting

```bash
pytest -v
ruff check src tests app.py
```
