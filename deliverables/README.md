# Deliverables

| Milestone | Report | Presentation | Tests | Sources |
|---|---|---|---|---|
| 1 | [PDF](pdf/Milestone_1.pdf) | – | – | [`Milestone_1.md`](Milestone_1.md) |
| 2 | [PDF](pdf/Milestone_2_Report.pdf) | [PDF](pdf/Milestone_2_Presentation.pdf) | [PDF](pdf/Milestone_2_Tests.pdf) | `Milestone_2.tex`, `Milestone_2_Presentation.tex`, `Milestone_2_Tests.tex`; requirements in [`milestone_2_reqs.md`](milestone_2_reqs.md) |
| 3 | [PDF](pdf/Milestone_3_Report.pdf) | [PDF](pdf/Milestone_3_Presentation.pdf) | [PDF](pdf/Milestone_3_Tests.pdf) | `Milestone_3.tex`, `Milestone_3_Presentation.tex`, `Milestone_3_Tests.tex`; working notes in [`Milestone_3_notes.md`](Milestone_3_notes.md) |
| 4 | – | – | – | not written yet; requirements, plan and results in [`Milestone_4_notes.md`](Milestone_4_notes.md) |

`pdf/` holds the submitted versions and is the only place PDFs are committed (`.gitignore` ignores `*.pdf` elsewhere).
The Milestone 2 PDFs were rebuilt from the sources on 2026-12-21, dated 23 November 2026 (the sources' last change).
The appendix of the Milestone 2 tests shows a placeholder for each log, because those logs were never committed.

## Folders

- `figures/`: images used by the reports and slides (`m3_dash_*.png` are stage dashboard screenshots, 2026-12-21).
- `test_generated/`: LaTeX tables written by `tests/e2e/make_tex.py` for the Milestone 2 tests.
- `test_logs/`: test output. `*.log` is ignored by git; add a log with `git add -f`.
- `build/`: LaTeX output, ignored by git.

## Building

In this folder, `latexmk -pdf Milestone_3.tex` writes `build/Milestone_3.pdf` (`latexmkrc` sets the output folder;
VS Code's LaTeX Workshop does the same through `.vscode/settings.json`). For a submission, copy the PDF into `pdf/`
under the names above; the course asks for `TeamName_Report.pdf`, `TeamName_Presentation.pdf` and `TeamName_Tests.pdf`.
