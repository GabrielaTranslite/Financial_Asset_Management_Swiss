# Multi-Source Financial Portfolio Pipeline

## Executive Summary

Medallion architecture pipeline consolidating 500K transactions from UBS, Credit Suisse, and NeoBank into a unified portfolio view (CHF 8.1B). Automated validation with batch data quality monitoring and hierarchical exposure analysis.

---

## 🏦 Business Context: The Custodian Problem

### The Challenge
Swiss Asset Managers face **Data Fragmentation** across multiple custodian banks. Each institution (for instance UBS, Credit Suisse, NeoBank) delivers portfolio data in different formats, identifier schemes, and quality standards:

* **UBS**: Uses Swiss tickers (NESN.SW, ROG.SW) with inconsistent data quality (null tickers, duplicate IDs)
* **Credit Suisse**: Mixed identifier scheme (tickers, ISINs, invalid tokens) across equities and fixed income
* **NeoBank**: Nested JSON structures requiring specialized parsing

### The Solution
This project implements a **Data Hub** that acts as a Multi-Custodian Aggregation layer, translating heterogeneous custodian feeds into a single, standardized **Golden Record**. The system processes 500K transactions representing CHF 8.1 billion in assets under management (AUM), demonstrating scalability for large-scale Asset Management & Investment Banking operations.

---

## 🏗️ Engineering Philosophy: The Medallion Architecture

### Three-Layer Design

![Medallion Architecture - Multi-Custodian Portfolio Pipeline](Asset%20Management%20Graph.png)
*Figure 1: End-to-end data flow from raw custodian feeds (Bronze) through validation (Silver) to analytics-ready aggregates (Gold)*

#### **Bronze Layer** (Raw Ingestion)
* **Purpose**: Capture raw custodian data exactly as received, preserving original formats
* **Sources**: 
  - Bank A (UBS): 125K records with intentional data quality issues
  - Bank B (Credit Suisse): 300K records with mixed identifier schemes
  - Bank C (NeoBank): 75K records in nested JSON format
* **Tables**: `bronze.bank_a_raw`, `bronze.bank_b_raw`, `bronze.bank_c_raw`
* **Storage**: Delta Lake format for ACID compliance

#### **Silver Layer** (Validated & Standardized)
* **Purpose**: Apply validation rules, standardize schema, implement non-destructive error handling
* **Unified Schema**: 
  ```
  txn_id, instrument, txn_date, qty, price_chf, source_bank, 
  is_valid (boolean), rejection_reason (string)
  ```
* **Non-Destructive Validation Strategy**:
  > **Insight**: In wealth management, dropping data is a risk. I implemented a Flagging Strategy. If a 1-million CHF trade is missing a ticker, we don't delete it; we flag it for the operations team. This prevents 'Missing Cash' errors in accounting.
  
  * NULL ticker → Flagged: "ERR: MISSING TICKER"
  * Negative/zero quantity → Flagged: "ERR: INVALID VOLUME"
  * Negative/zero price → Flagged: "ERR: INVALID PRICE"

* **Data Quality Metrics**:
  - Total records: 495K
  - Valid records: 481,694 (97.3%)
  - Flagged records: 13,306 (2.7%)
  - Preserved for audit: 100%

* **Table**: `silver.transactions_unified`

#### **Gold Layer** (Business Intelligence Ready)
* **Purpose**: Enrich with metadata, aggregate for analytics, provide regulatory-ready views
* **Security Master / Metadata Lookup**:
  > **Insight**: "I built a Security Master lookup to resolve the mismatch between Tickers (NESN.SW) and ISINs (CH0038863350), ensuring they roll up to the same parent entity."
  
  * Metadata table (`silver.metadata_lookup`): 11 securities mapped to ultimate parent entities
  * Handles multiple identifier types: Swiss tickers, ISINs, legacy identifiers
  * Asset class classification: Equities, Fixed Income

* **Legacy Entity Mapping**:
  > **Insight**: "To maintain historical auditability, I preserved original identifiers (e.g., CS.US) but used a metadata join to map them to the current Parent Entity (UBS Group AG). This provides accurate risk exposure without losing data lineage."
  
  * Credit Suisse (CS.US) → UBS Group AG (post-merger parent)
  * Maintains data lineage for regulatory compliance

* **Tables**: 
  - `gold.portfolio_summary`: 15 holdings aggregated by instrument
  - `gold.quality_health_report`: Value-at-Risk analysis of data quality issues

---

## 📊 Gold Analytics Features

### 1. Value-at-Risk (VaR) Data Quality Dashboard
> **Insight**: I created a specific dashboard for Data Quality Health. It doesn't just show 'how many' rows are broken, but 'how much money' is tied up in those broken rows. This allows managers to prioritize fixing high-value errors first.

![Asset Management Dashboard - Portfolio Analytics](Asset_Management_Dashboard.png)
*Figure 2: Interactive dashboard showing portfolio exposure by bank, asset class, parent company, and data quality metrics*

**Dashboard Widgets**:
* **Exposure per Bank**: Bar chart showing total portfolio value by custodian
* **Portfolio by Parent Company**: Hierarchical risk aggregation (8 parent entities)
* **Exposure by Asset Class**: Pie chart comparing Equities vs Fixed Income
* **Error Types by Bank**: Tracks rejection reasons by source
* **Top 5 Holdings**: Largest positions for concentration risk monitoring

### 2. AUM Scalability Testing
> **Insight**: The pipeline was tested with 500k records, simulating a multi-billion CHF portfolio. This demonstrates the scalability of the Spark engine for large-scale Asset Management operations.

**Key Portfolio Metrics**:
* **Total AUM**: CHF 8.1 billion
* **By Custodian**:
  - Credit Suisse: CHF 6.2B (76%)
  - UBS: CHF 1.4B (17%)
  - NeoBank: CHF 457M (6%)
* **Top Holdings**:
  1. UBS Group AG (UBSG.SW): CHF 692M
  2. UBS Corporate Bond 2027: CHF 690M
  3. Nestlé SA (NESN.SW): CHF 688M
  4. Swiss Government Bond 2025: CHF 688M
  5. Credit Suisse Legacy (CS.US): CHF 687M

### 3. Automated Reconciliation
* **Duplicate Handling**: Deduplication logic reduced UBS records from 125K to 120K
* **Volume Normalization**: Corrected Bank B volume range from 0-500 to 0-100 to match Bank A distribution
* **Parent Entity Rollup**: Aggregates exposure across multiple identifiers to ultimate parent (e.g., UBSG.SW + CS.US + CH0444555666 → UBS Group AG: CHF 2.42B)

---

## 🔒 Data Governance & Lineage

### Schema Evolution Strategy
* **Union by Name**: Using `unionByName(allowMissingColumns=True)` for flexible schema merging
* **Future-Proof Design**: Ready to accommodate new columns from custodian feed updates without pipeline breaks

### Audit Trail
* **Bronze Layer**: Raw data preserved indefinitely for regulatory lookback
* **Silver Layer**: Validation flags maintain full history of data quality issues
* **Gold Layer**: Point-in-time snapshots for historical performance analysis

### Data Lineage
* **Source Tracking**: Every record maintains `source_bank` attribute through all layers
* **Identifier Provenance**: Original instruments preserved (e.g., CS.US) alongside ultimate parent mapping
* **T+1 Processing Readiness**: Delta Lake ACID properties enable daily batch processing with auditability

---

## ⚙️ Orchestration & Stateful Pipeline Design

### Stateful Architecture
> **Insight**: "By persisting data into Delta tables between layers, I ensured the pipeline is Stateful. This allows for easy auditing at the Silver layer and ensures the Gold layer always has a consistent 'point-in-time' view of the portfolio."

**Benefits**:
* **Incremental Processing**: Bronze layer can be rerun without affecting downstream layers
* **Layer Independence**: Silver validation can be updated without re-ingesting raw data
* **Rollback Capability**: Delta Lake time travel enables point-in-time recovery

### Pipeline Components
1. **Bronze Notebooks**: Generate synthetic custodian data (UBS, Credit Suisse, NeoBank)
2. **Silver Notebook**: Validation, standardization, union logic
3. **Gold Notebook**: Metadata enrichment, aggregation, analytics views
4. **Dashboard**: Batch-processed quality audits with 6 widgets.

### Technology Stack
* **Storage**: Delta Lake (ACID transactions, time travel)
* **Compute**: Apache Spark (distributed processing for 500K records)
* **Orchestration**: Databricks Workflows
* **Visualization**: Databricks AI/BI Dashboards

---

## 🎯 Key Capabilities

### Multi-Custodian Aggregation
✅ Demonstrated with 3 Swiss banks (UBS, Credit Suisse, NeoBank)  
✅ Handles heterogeneous data formats (CSV, JSON, nested structures)  
✅ Scalable to 500K+ transactions
✅ Applicable to any fragmented multi-source financial data (Market Data, ERP feeds, Transaction logs)

### Security Master / Metadata Lookup
✅ Resolves ticker/ISIN mismatches  
✅ Maps to ultimate parent entities  
✅ Asset class classification (Equities, Fixed Income)

### Automated Reconciliation
✅ Non-destructive validation (97.3% pass rate)  
✅ Duplicate detection and deduplication  
✅ Cross-bank normalization

### Data Lineage & Auditability
✅ Three-layer medallion architecture  
✅ Preserved source identifiers  
✅ Historical merger tracking (Credit Suisse → UBS)

### Independent Asset Management (IAM) Logic
✅ Concentration risk monitoring (top holdings)  
✅ Hierarchical exposure aggregation (parent companies)  
✅ Asset class diversification analysis

### T+1 Processing Readiness
✅ Delta Lake ACID properties  
✅ Stateful pipeline design  
✅ Point-in-time consistency

---

## 📈 Results & Impact

### Data Quality Improvement
* **Before**: Fragmented data across 3 custodians with inconsistent quality
* **After**: 97.3% validation pass rate with full audit trail of flagged records

### Operational Efficiency
* **Before**: Manual reconciliation of custodian feeds
* **After**: Automated pipeline processing 500K records with hierarchical aggregation

### Risk Management
* **Portfolio Concentration**: Top 5 holdings represent CHF 3.4B (42% of AUM)
* **Counterparty Exposure**: UBS Group AG concentration (CHF 2.42B) identified
* **Data Quality Risk**: CHF 686M flagged for unknown parent entity

---

## 🚀 Future Enhancements

1. **Real-Time Streaming**: Migrate from batch to streaming ingestion using Kafka/Kinesis
2. **Machine Learning**: Anomaly detection for unusual trade patterns
3. **Regulatory Reporting**: FINMA compliance reports (CAGR, MIFID II)
4. **Performance Attribution**: Return calculation by sector/asset class
5. **Multi-Currency Support**: FX rate integration for USD, EUR, GBP positions

---

## 📂 Project Structure

```
Portfolio_Data_Quality_Project/
├── Bronze_Layer_Notebook.ipynb          # Raw data ingestion (3 banks)
├── Silver_Layer_Notebook.ipynb          # Validation & standardization
├── Gold_Layer_Notebook.ipynb            # Metadata enrichment & aggregation
├── Gold_Layer_Dashboard.lvdash.json     # BI dashboard (9 widgets)
└── README.md                             # This file
```

---

## 👤 Author

**Gabriela Janiszewska**  
Data Engineer | Databricks Specialist  
Focus: Wealth Management Data Pipelines, Multi-Custodian Aggregation  
E-mail: [gabrielajaniszewska@translite.pl](mailto:gabrielajaniszewska@translite.pl)

---

## 📝 License

This project is a demonstration of medallion architecture principles for portfolio management data pipelines.
