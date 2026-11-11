---
paths:
  - "report/**/*.tex"
  - "report/**/*.bib"
  - "report/**/*.sty"
---
# LaTeX report rules
- Engine: pdflatex (`inputenc` utf8 + `fontenc` T5, vntex fonts). Main: report/main.tex. Never add `fontspec`/`babel`; keep T5 encoding.
- Structure:
  - `main.tex`: `article` class, loads `hcmut`, `float`, `booktabs`; sets `\parindent 2em`, `\leftmargini 2em`; `\include`s sections in order.
  - `hcmut.sty`: all packages, page geometry, header (logo + school/faculty) and footer (course, semester, `Trang x/y`), `\subsubsubsection`, listing style. Do not edit unless asked.
  - `Sections/1-Title.tex`: title page + `\tableofcontents`.
  - `Sections/<topic>.tex`: one top-level `\section` per file, included via `\include{Sections/<name>}` (each starts a new page).
  - `Images/`: school logo and user-provided technology images (used in the "Định nghĩa" part of each technology in `tech.tex`). `figures/`: all report images (Excalidraw PNG exports, screenshots, charts). `diagrams/`: `.excalidraw` sources.
- New section file: create `Sections/<name>.tex`, add `\include{Sections/<name>}` to `main.tex` in reading order.
- Headings: `\section` > `\subsection` > `\subsubsection` > `\subsubsubsection` (custom, 4th level `x.y.z.a`). All numbered; TOC depth 3. Title-style Vietnamese, English term in parentheses if useful: `\subsection{Kho dữ liệu (Data Warehouse)}`.
- Figures: `[H]` placement, `\centering`, width as `\linewidth` fraction or fixed cm (≤ 15cm), caption below, then label `fig:<kebab-name>`. Unique labels.
  ```latex
  \begin{figure}[H]
      \centering
      \includegraphics[width=0.8\linewidth]{figures/<name>.png}
      \caption{<Mô tả tiếng Việt>}
      \label{fig:<name>}
  \end{figure}
  ```
- Tables: `table` float `[htbp]` (or `[H]`), `\centering`, `booktabs` (`\toprule`/`\midrule`/`\bottomrule`, no vertical rules), bold header row, caption below table, label `tab:<snake_name>`.
  ```latex
  \begin{table}[htbp]
    \centering
    \begin{tabular}{@{}ll@{}}
    \toprule
    \textbf{Thuộc tính} & \textbf{Giá trị} \\ \midrule
    ... & ... \\
    \bottomrule
    \end{tabular}
    \caption{<Mô tả>}
    \label{tab:<name>}
  \end{table}
  ```
- Listings: `\begin{lstlisting}[style=CStyle, language=<Python|SQL|...>, caption={...}, label={lst:<name>}]`. Caption below (style default). Keep snippets short.
- Lists: `itemize` with bold lead term ending in colon: `\item \textbf{Thuật ngữ:} giải thích.` Use `enumerate` for ordered steps.
- Inline: `\textit{}` for English terms/table names on first use, `\texttt{}` for code identifiers, file names, config keys. Escape `_` (`student\_id`).
- Links: `\url{...}`. Citations: `\cite{key}` with `~` before it (`dữ liệu~\cite{kuzilek2017oulad}`); entries in `report/references.bib`, style `ieeetr`, heading "Nguồn tham khảo". Web sources: `@misc` with `howpublished = {\url{...}}` and `note = {Truy cập dd/mm/yyyy}`. Every number taken from a paper or web page needs a citation. At most 15 references, only trustworthy sources (official docs, textbooks, peer-reviewed papers, the dataset page), at most one link per entry; tool docs use the documentation root URL.
- Numbers in prose and tables: Vietnamese format, dot for thousands and comma for decimals (`10.655.280`, `37,9\%`). Numbers measured on `dataset/` must match a reproducible script output.
- Cross-references: `Hình~\ref{fig:...}`, `Bảng~\ref{tab:...}`.
- Paragraphs: separate with a blank line; do not end paragraphs with `\\`. Use `\newpage` only to fix bad page breaks.
- Vietnamese typography: full diacritics, UTF-8; units with a space (`10 GB`, `2 giây`); English technical terms kept as-is, Vietnamese gloss in parentheses where helpful (`độ trễ (latency)`); refer to the authors as "nhóm".
- Terminology: technical terms used as criteria or concept names stay English (latency, throughput, thread, transaction, micro-batch, star schema, application, ...). First mention in document order: `tiếng Việt (\textit{English})`; afterwards English only. Every such term must be in `Sections/terms.tex` (Danh mục thuật ngữ, sorted by English). Table criteria columns use English. Diagram labels are English. Chapter (`\section`) titles stay Vietnamese.
- Title page placeholders are filled. Remove `% TODO` when a section is written.
