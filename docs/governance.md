# Data Governance Policy

**Applies to:** the AgriLakehouse catalog (`agri_lakehouse` by default).
**Version:** 0.1 (pilot). Review at least once a year and whenever a new data source or partner is added.

## 1. Principles

1. **Public by default, private by exception.** Pilot data is public. Anything contributed by a farmer, co-op or nonprofit is treated as confidential unless the contributor agrees otherwise in writing.
2. **Least privilege.** Access is granted to groups, with the minimum permissions needed.
3. **Transparency.** Every table has an owner, description, source and documented limitations.
4. **Accountability.** Pipeline runs and quality results are logged and auditable.
5. **Do no harm.** Outputs are research decision-support, not agronomic, legal or financial advice.

## 2. Roles

| Role | Responsibilities |
|---|---|
| Data owner | Accountable for the platform, access decisions and policy |
| Data steward (per source) | Keeps source documentation and quality rules current |
| Engineer | Builds and operates pipelines; no standing write access to production gold tables outside deployment |
| Analyst / researcher | Reads silver and gold; creates work in a sandbox schema |
| Partner reader | Read-only access to selected gold tables or dashboards |

## 3. Data classification

| Class | Examples | Handling |
|---|---|---|
| Public | NASS, USDM, NOAA, SSURGO and derived county features | Open within the platform; may be published with attribution |
| Internal | Pipeline logs, DQ results, draft models | Team access only |
| Confidential | Any farmer-, field- or farm-level data, contact details, financial data | Separate restricted catalog or schema; written data-sharing agreement; minimum necessary access |

No personally identifiable information (PII) is stored in the pilot. If any is introduced, a privacy review is required first.

## 4. Unity Catalog structure and access

| Object | Purpose | Reader groups | Writer groups |
|---|---|---|---|
| `agri_lakehouse.bronze` | Raw loaded data | `agri_engineers` | `agri_engineers` (pipeline identity) |
| `agri_lakehouse.silver` | Cleaned data | `agri_engineers`, `agri_analysts` | `agri_engineers` (pipeline identity) |
| `agri_lakehouse.gold` | Analysis-ready features | `agri_engineers`, `agri_analysts`, `agri_readers` | `agri_engineers` (pipeline identity) |
| `agri_lakehouse.governance` | DQ and run logs | `agri_admins`, `agri_engineers` | pipeline identity |
| `agri_lakehouse.sandbox` | Analyst experiments | `agri_analysts` | `agri_analysts` |

Grants are scripted in `sql/01_governance.sql`. Changes to grants go through a pull request.

- Pipelines run as a **service principal**, not a personal account.
- Use account-level groups synced from your identity provider.
- Review group membership quarterly.

## 5. Secrets and credentials

- API keys are stored in a Databricks secret scope (`agrilakehouse`), with access limited to the pipeline identity and admins.
- Keys must never appear in code, notebooks, logs or issue trackers. Rotate a key immediately if exposed.

## 6. Metadata and documentation

- Every table and column has a **comment** (set in SQL or at creation).
- Tables carry **tags**: `layer` (bronze, silver, gold), `source`, `classification`, `owner`.
- The data dictionary (`docs/data_dictionary.md`) is updated in the same pull request as any schema change.

## 7. Data quality

- Quality rules run in `silver_transform.py` and `gold_features.py` and write to `governance.dq_results`.
- Checks include: key not null, valid FIPS format, value ranges (for example percentages from 0 to 100), duplicate keys and freshness.
- A rule failing above its threshold stops the pipeline before gold tables are rebuilt.
- Suppressed or missing source values are **flagged, not imputed**, at silver. Any imputation happens downstream and is documented.
- Review `dq_results` after each run and record known exceptions.

## 8. Lineage, audit and retention

- Unity Catalog lineage shows table and column dependencies automatically.
- Platform audit logs and system tables are available to admins for access reviews.
- `governance.pipeline_runs` records run time, status and row counts.
- **Retention:** raw landing files are kept for at least 2 years (or as long as needed to reproduce published results). Bronze, silver and gold can be rebuilt from landing. Delta time travel is used for short-term recovery.

## 9. Farmer-, field- or partner-contributed data

If a partner wants to contribute data in the future:

1. Sign a **data-sharing agreement** covering purpose, permitted use, retention, deletion, publication of results and who owns the data.
2. Collect only what is needed. Prefer aggregated data (county or larger region) over farm- or field-level data.
3. Store it in a **separate restricted catalog or schema** with named group access and row/column-level protections as needed.
4. De-identify before any analysis or publication. Avoid releasing small-cell results that could identify a farm.
5. Allow the contributor to request deletion.
6. Do not use contributed data to train shared or public models without explicit written consent.

## 10. AI and model governance

- Each model has a **model card**: purpose, data, method, validation, metrics, limitations and intended users.
- Validate with temporal and spatial holdouts. Publish uncertainty and failure modes.
- An LLM-based assistant must answer only from approved sources, show citations, refuse or refer out for pesticide dosing, legal and financial questions, and be tested by agronomists before release.
- Log assistant failures and corrections (without personal data) and review them regularly.
- Disclose AI assistance in documentation and publications where journals or partners require it.

## 11. Incident response

1. Contain: revoke access or rotate credentials.
2. Assess: what data and who was affected.
3. Notify: affected partners promptly, and follow any contractual or legal duties.
4. Fix and document the cause and the corrective action.

## 12. Change management

- All changes (code, SQL, grants, docs) go through pull requests with at least one review where possible.
- Breaking schema changes are announced to partners and noted in a changelog.
- Source API changes are tracked as issues.

## 13. Open questions for the first partner meeting

- Who owns the pilot outputs, and how may they be published?
- Does the partner have its own data policies we must follow?
- Which questions would be most useful to farmers served by the partner?
- What level of expert review is the partner willing to provide?
