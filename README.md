# Measuring Learning Performance in 29 US Clinical AI Deployments

**Course:** Health Data Management and Analytics  
**Team:** Brandon LeSean Jackson & Prince Annor  
**Locked Version:** `v1.0.0-locked` (Random Seed: `2026`)

## Overview
This repository implements our six-phase measurement study of the 29 US clinical AI deployments from the 105-study global corpus (Li et al., *npj Digital Medicine* 2025), using the WCM/NYP Postpartum Depression CDS deployment (Zhang et al., *AMIA Summits* 2024; Joly et al., *BMJ Open* 2026) as an internal reference lifecycle.

It includes:
- **Seeded stratified 10-dev / 19-held-out split** (`outputs/split_manifest.json`) with read-only corpus discipline
- **Normalized 3-table SQLite schema** (`object`, `event`, `event_object`) and one **locked SQL indicator query library** (`src/schema_queries.sql`) with zero row-specific logic
- **Public-records extraction pipeline** (`src/lhs_pipeline.py`) querying ClinicalTrials.gov v2, Crossref, and openFDA APIs across 3 logged runs
- **Bonus HL7 FHIR R4 Bundle exporter & round-trip verifier** (`outputs/fhir_bundle_examples.json`) confirming 100% identical indicator recovery on `G40_007` and `WCM_PPD_REF`
- **Phase 4–6 evaluation engines** (observability report, reliability checks, schema sufficiency, and convergent validity with Cliff's delta & bootstrap 95% CIs)

## Repository Structure
```text
lhs-29-us-ai-deployments/
├── README.md
├── requirements.txt
├── run_all.sh
├── src/
│   ├── lhs_pipeline.py                          # Main runnable pipeline (Phases 3–6 + FHIR R4 bonus)
│   └── schema_queries.sql                       # 3-table DDL + locked indicator SQL query
├── data/
│   ├── raw/
│   │   ├── AI_deployment_corpus_test.xlsx       # Read-only 105-study first-pass corpus
│   │   └── G40_007.xlsx                         # Worked example verification sheet
│   └── verified/
│       └── Deliverable_2_Verification_Workbook.xlsx  # Dual-coded 29 US verification workbook
├── outputs/
│   ├── split_manifest.json                      # Seeded 10/19 split + SHA-256 lock hash
│   ├── pipeline_3runs_output.csv                # 3-run extraction log
│   ├── fhir_bundle_examples.json                # Exported HL7 FHIR R4 Bundles
│   ├── pipeline_results_summary.json            # Computed Phase 3–6 metrics
│   └── lhs_cycles.db                            # Generated SQLite database
└── deliverables/
    ├── Deliverable_1_Codebook_Crosswalk.docx
    ├── Deliverable_5_Final_Report.docx
    └── Deliverable_5_Team_Presentation.pptx
```

## Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Run the locked pipeline (offline / reproducible mode)
```bash
python3 src/lhs_pipeline.py
```
This reads `data/raw/AI_deployment_corpus_test.xlsx` (read-only), generates `outputs/lhs_cycles.db`, verifies the FHIR R4 round-trip on `G40_007` and `WCM_PPD_REF`, and prints/saves the Phase 3–6 summary tables to `outputs/`.

### 3. Run with live public API queries (ClinicalTrials.gov v2, Crossref, openFDA)
```bash
python3 src/lhs_pipeline.py --live-api
```

## Key Findings Summary
- **First-pass T2 bug fixed:** The corpus column `T2_eval_start_to_eval_end_d` stored IRB-to-start (`158d` on `G40_007` vs. true `364d` trial duration) and left `27/29` rows blank. Separating `T2a` (eval duration) and `T2b` (approval-to-start) raised `T2a` expression from `6.9%` to `89.7%`.
- **FHIR R4 round-trip:** Exact match (`True`) on all indicators for both `G40_007` and `WCM_PPD_REF`.
- **Phase 4 reliability (19 held-out rows):** Event recall = `91.9%` (`91/99`, pass >= 85%); 30-day interval accuracy = `91.3%` (`42/46`, pass >= 80%); inter-coder status kappa = `0.7778`.
- **Phase 5 sufficiency:** `99.62%` (`263/264`) of events fit the 6 core types; `1` extension candidate (`agent_status_change` on `G40_033`); `0` new types in the last 5 cycles.
