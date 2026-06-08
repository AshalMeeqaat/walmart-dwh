# Running the Project

Complete step-by-step guide to reproduce the full pipeline from raw CSVs to OLAP query results.

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Python | 3.10+ | ETL pipeline |
| MySQL Server | 8.x | Data Warehouse storage |
| MySQL Workbench | Any | Running SQL scripts |
| Jupyter Notebook | Optional | Notebook-based exploration |

---

## 1. Clone and Install

```bash
git clone https://github.com/23i-2586/walmart-dwh.git
cd walmart-dwh

python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate

pip install -r requirements.txt
```

---

## 2. Verify Data Files

Confirm these three files are present in `data/raw/`:

```
data/raw/
├── transactional_data.csv      (~550,000 rows)
├── customer_master_data.csv    (~5,900 rows)
└── product_master_data.csv     (~3,600 rows)
```

All three are already included in the repository.

---

## 3. Create the Star Schema in MySQL

Open MySQL Workbench and connect to your local MySQL server.

Run the schema script:
```sql
source /full/path/to/walmart-dwh/sql/Create-DW.sql
```

Or paste the contents of `sql/Create-DW.sql` directly into the Workbench query window and execute.

This script will:
- Drop and recreate the `dwh_project` database
- Create `dim_customer`, `dim_product`, `dim_store`, `dim_supplier`, `dim_date`
- Create `fact_sales` with all foreign keys
- Create `master_table_sale` (the denormalized table used by OLAP queries)

---

## 4. Run the HYBRIDJOIN ETL Pipeline

```bash
cd src
python Hybrid-Join.py
```

**What happens:**
1. Customer and product master data load into memory
2. Producer thread starts reading `transactional_data.csv` into the stream buffer
3. Joiner thread runs HYBRIDJOIN — enriches each stream tuple and writes `data/processed/dw_loaded.csv`
4. You will be prompted for MySQL credentials:

```
--- MySQL Connection ---
Host     [localhost]:          ← press Enter for localhost
User     [root]:               ← press Enter for root
Password:                      ← type your MySQL password (hidden)
Database [dwh_project]:        ← press Enter for dwh_project
```

5. The loader batch-inserts all enriched rows into `master_table_sale` (1,000 rows per batch)

**Expected output:**
```
Loading master data...
  Customers loaded : 5891 records
  Products loaded  : 3631 records

[Phase 1/2] Starting HYBRIDJOIN (producer + joiner)...
[Producer] Done — 550068 tuples streamed.
[Joiner] HYBRIDJOIN complete → data/processed/dw_loaded.csv (550068 rows)

[Phase 3] Loading enriched data into MySQL...
  Inserted 1000 rows...
  Inserted 2000 rows...
  ...
[Loader] Done — 550068 rows loaded into master_table_sale.
✔ All phases complete.
```

**Runtime:** Expect 5–15 minutes depending on machine speed (550k rows, 2 threads).

---

## 5. Run OLAP Queries

In MySQL Workbench, open `sql/Queries-DW.sql` and execute.

Queries run sequentially Q1 → Q20. You can also run individual queries by highlighting them and pressing Ctrl+Enter.

Save result screenshots to the `results/` folder.

---

## 6. Optional — Jupyter Notebook

```bash
pip install jupyter
jupyter notebook notebooks/hybridjoin_etl.ipynb
```

- **Cell 0** — HYBRIDJOIN implementation (producer + joiner, outputs `dw_loaded.csv`)
- **Cell 1** — MySQL loader (reads `dw_loaded.csv`, inserts into `master_table_sale`)

Note: Cell 1 in the notebook has hardcoded credentials (`password: "1234"`). Update them before running, or use the standalone `src/Hybrid-Join.py` which prompts at runtime.

---

## Common Issues

| Problem | Fix |
|---------|-----|
| `ModuleNotFoundError: mysql.connector` | Run `pip install mysql-connector-python` |
| `Access denied for user 'root'` | Check MySQL password; ensure the user has CREATE/INSERT privileges |
| `Unknown database 'dwh_project'` | Run `Create-DW.sql` first — it creates the database |
| `FileNotFoundError: transactional_data.csv` | Run `python Hybrid-Join.py` from the `src/` directory |
| ETL runs but `dw_loaded.csv` is empty | Check that `customer_master_data.csv` Customer_IDs match those in `transactional_data.csv` |
| Q12/Q15 queries give wrong results | These use MySQL user variables — run them as a single statement, not line by line |

---

## Notes on the Notebook Credentials

> ⚠️ **Placeholder alert:** Cell 1 of `notebooks/hybridjoin_etl.ipynb` contains:
> ```python
> "password": "1234",
> "database": "dwh_projects",   ← note the 's' — update to 'dwh_project'
> ```
> Update these to match your MySQL setup before running Cell 1.
> The standalone `src/Hybrid-Join.py` handles credentials safely at runtime.
