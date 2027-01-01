"""Static, offline-readable navigation for a verified official snapshot.

Only the exporter's admitted records enter the pages. Keep evaluator prose and
example input at the signed source revision. Never render package HTML or MDX.
"""
from contextlib import contextmanager
from html import escape

HEADER = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<link rel="stylesheet" href="directory.css"><title>Official evaluators · Vigilo</title>
<main><header>AGENT VIGILO &nbsp; / &nbsp; OFFICIAL EVALUATORS</header>"""
STYLE = """
body{margin:0;background:#f5f7fa;color:#182942;font:1rem/1.6 system-ui,sans-serif}
main{margin:auto;max-width:62rem;padding:3rem 5%;overflow-wrap:anywhere}
header{letter-spacing:.14em;color:#146458;font-size:.8rem;font-weight:700}
h1,h2{line-height:1.25}h1{font-size:clamp(1.7rem,5vw,3rem)}
article{padding:1rem 1.5rem;margin:1rem 0;background:white;border:1px solid #d7dfe6;border-radius:.6rem}
a{color:#07588a;text-underline-offset:.2em}input,code{display:block;padding:.75rem;border-radius:.3rem}
input{font:inherit;width:100%;border:1px solid #6c8197;box-sizing:border-box}
code{background:#eaf4f2;color:#153f3b;white-space:pre-wrap}
"""
SEARCH = """const query = document.querySelector('input');
const entries = document.querySelectorAll('article');
function filter() {
  const term = query.value.trim().toLowerCase();
  let count = 0;
  for (const entry of entries) {
    entry.hidden = !entry.textContent.toLowerCase().includes(term);
    if (!entry.hidden) count++;
  }
  document.querySelector('output').textContent = count + ' matches';
}
query.addEventListener('input', filter);
filter();
"""


class Site:
    def __init__(self, root, token):
        self.root = root
        self.token = escape(token)
        root.mkdir()
        (root / "directory.css").write_text(STYLE, encoding="utf-8")
        (root / "filter.js").write_text(SEARCH, encoding="utf-8")
        self.index = root / "index.html"
        self.index.write_text(HEADER + """
<h1>Available evaluators</h1>
<label>Search by name, task type or collection<input type="search"></label>
<output aria-live="polite"></output><script defer src="filter.js"></script>
""", encoding="utf-8")

    @contextmanager
    def detail(self, summary, repo):
        name = escape(summary["name"])
        link = repo + ".html"
        tags = escape(" · ".join(summary["task_types"] + summary["collections"]))
        with self.index.open("a", encoding="utf-8") as index:
            index.write(f'<article><h2><a href="{link}">vigilo/{name}</a></h2>'
                        f'{escape(summary["latest"])} · {escape(summary["state"])} · '
                        f'{summary["archive_bytes"]:,} archive bytes<p>{tags}</p></article>\n')
        with (self.root / link).open("x", encoding="utf-8") as out:
            out.write(HEADER + f'<p><a href="index.html">All evaluators</a></p><h1>vigilo/{name}</h1>')
            yield out
            out.write("</main></html>\n")

    def version(self, out, ref, row, summary, case_bytes, commit):
        name = ref.split("/")[1].split(":")[0]
        base = f"https://github.com/agent-vigilo/vigilo/blob/{commit}/evaluators/{name}"
        state = row["state"]
        ref = escape(ref)
        out.write(f'<article><h2>{ref}</h2><p>{escape(state)} · '
                  f'Compatible with WIT {escape(row["wit"]["version"])} · {row["archive"]["bytes"]:,} archive bytes · '
                  f'{case_bytes:,} optional case bytes</p><code>{escape(row["publication_id"])}</code>')
        if summary:
            out.write("<p>Tasks · " + escape(", ".join(summary["task_types"])) + "</p><ul>")
            for group in summary["collections"]:
                out.write(f'<li>{escape(group["name"])} · {group["case_count"]:,} cases</li>')
            out.write("</ul>")
        else:
            out.write("<p>No bundled cases.</p>")
        out.write(f'<p><a href="{base}/README.md">README and examples</a> · '
                  f'<a href="{base}/example-input.json">Sample input</a> · '
                  f'<a href="https://github.com/agent-vigilo/vigilo/commit/{commit}">Source changes</a></p>')
        if state in ("active", "deprecated", "yanked"):
            if state != "active":
                out.write("<p>Review the release status before installing this exact version.</p>")
            out.write(f'<code>vigilo evaluator official {ref} install --snapshot {self.token}</code>'
                      '<p>For an offline install, append <samp>--from-dir PATH_TO_MIRROR</samp>.</p>'
                      f'<code>vigilo evaluator {ref} test --input-file evaluators/{name}/example-input.json</code>')
        out.write("</article>\n")

    def finish(self):
        with self.index.open("a", encoding="utf-8") as index:
            index.write(f'<details><summary>Snapshot</summary><code>{self.token}</code></details></main></html>\n')
