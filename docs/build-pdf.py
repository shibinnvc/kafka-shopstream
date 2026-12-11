"""
Builds the study guide:
  docs/guide/*.md  ->  KAFKA_STUDY_GUIDE.md (root)  ->  docs/*.html  ->  Kafka-Complete-Study-Guide.pdf (root)

  pip install markdown
  python3 docs/build-pdf.py          # needs Google Chrome installed (headless print to PDF)
"""
import glob
import os
import subprocess
import sys

import markdown

DOCS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(DOCS)  # final guide + PDF go to the project root
parts = sorted(glob.glob(os.path.join(DOCS, "guide", "*.md")))
md_text = "\n\n".join(open(p, encoding="utf-8").read() for p in parts)

with open(os.path.join(ROOT, "KAFKA_STUDY_GUIDE.md"), "w", encoding="utf-8") as f:
    f.write(md_text)

body = markdown.markdown(md_text, extensions=["tables", "fenced_code", "md_in_html", "sane_lists"])

CSS = """
@page { size: A4; margin: 16mm 14mm 18mm 14mm;
        @bottom-right { content: counter(page); font: 9pt sans-serif; color: #888; } }
* { box-sizing: border-box; }
body { font-family: -apple-system, "Segoe UI", "Helvetica Neue", Arial, sans-serif; font-size: 10.2pt;
       line-height: 1.5; color: #1d1d1b; }
h1 { font-size: 21pt; color: #12306e; border-bottom: 3px solid #ffb84d; padding-bottom: 4px; margin: 0 0 12px; }
h2 { font-size: 14pt; color: #1f4fd1; margin: 20px 0 8px; }
h3 { font-size: 11.5pt; color: #1d1d1b; margin: 16px 0 6px; }
p, li { orphans: 3; widows: 3; }
code { font-family: "SF Mono", Menlo, Consolas, monospace; font-size: 8.6pt; background: #f1efe8;
       padding: 1px 4px; border-radius: 3px; }
pre { background: #1e2230; color: #e8e6df; padding: 10px 12px; border-radius: 6px; font-size: 8.1pt;
      line-height: 1.35; white-space: pre-wrap; word-break: break-word; page-break-inside: avoid; }
pre code { background: none; color: inherit; padding: 0; font-size: inherit; }
table { border-collapse: collapse; width: 100%; margin: 8px 0 12px; font-size: 8.9pt; page-break-inside: auto; }
tr { page-break-inside: avoid; }
th { background: #12306e; color: #fff; text-align: left; padding: 5px 6px; }
td { border-bottom: 1px solid #e2e0d8; padding: 4px 6px; vertical-align: top; }
tr:nth-child(even) td { background: #faf9f5; }
blockquote { margin: 10px 0; padding: 8px 12px; background: #fff7e8; border-left: 4px solid #ffb84d; }
blockquote p { margin: 0; }
.pagebreak { display: none; }
h1 { page-break-before: always; }
.cover h1 { page-break-before: avoid; }
.cover { height: 240mm; display: flex; flex-direction: column; justify-content: center; padding: 0 16mm;
         background: linear-gradient(160deg, #12306e 0%, #1f4fd1 70%); color: #fff; border-radius: 10px;
         page-break-after: always; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
.cover h1 { font-size: 34pt; color: #fff; border-bottom-color: #ffb84d; }
.cover h2 { color: #ffd591; font-size: 15pt; font-weight: 500; }
.cover p { font-size: 11pt; color: #e6ecff; }
.cover code { background: rgba(255,255,255,.15); color: #fff; }
"""

html = f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Apache Kafka - Complete Study Guide</title>
<style>{CSS}</style></head><body>{body}</body></html>"""

html_path = os.path.join(DOCS, "Kafka-Complete-Study-Guide.html")
pdf_path = os.path.join(ROOT, "Kafka-Complete-Study-Guide.pdf")
with open(html_path, "w", encoding="utf-8") as f:
    f.write(html)

chrome_candidates = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
]
chrome = next((c for c in chrome_candidates if os.path.exists(c)), None)
if not chrome:
    sys.exit(f"Chrome not found. Open {html_path} in a browser and Print -> Save as PDF.")

subprocess.run([chrome, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
                f"--print-to-pdf={pdf_path}", "file://" + html_path], check=True,
               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
print("Wrote", pdf_path)
