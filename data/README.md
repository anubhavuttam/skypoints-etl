# Sample data

| File | Origin |
|---|---|
| `sample/members_20240115.txt` | Flat-file sample from the assessment PDF. |
| `sample/redemptions_20240115.json` | JSON redemption sample from the assessment PDF. |
| `sample/extracts/{AUS.xlsx,USA.csv,IND.csv}` | The three country datasets shared with the assessment. The originals were view-only on SharePoint, so these were re-created cell-for-cell from what Excel Online displayed. Swap in the originals if you have them; the readers don't care. |

The data problems in these files (mixed date formats, `NULL` strings, an invalid month,
short member IDs, `AU` vs `AUS`) are kept on purpose: they are what the validations test.
