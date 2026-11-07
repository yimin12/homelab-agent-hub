// Markdown -> standalone, script-free HTML for printing (no network). Usage: node render.mjs in.md out.html
// Raw HTML in the markdown is escaped: report text may quote third-party content.
import { marked } from "marked";
import fs from "fs";

const [inp, out] = process.argv.slice(2);
const md = fs.readFileSync(inp, "utf8");
const esc = (s) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
marked.use({
  renderer: {
    html(token) { return esc(typeof token === "string" ? token : token.text || ""); },
    link(token) {
      const href = /^(https?:|mailto:|#)/i.test(token.href || "") ? token.href : "";
      return `<a href="${esc(href).replace(/"/g, "&quot;")}">${this.parser.parseInline(token.tokens)}</a>`;
    },
    image(token) { return `[${esc(token.text || "image")}]`; }, // no remote fetches while printing
  },
});
const title = esc((md.match(/^#\s+(.+)$/m) || [, "报告"])[1]);
const css = `
@page { size: A4; margin: 18mm 16mm 18mm 16mm; }
body { font-family: "PingFang SC", "Hiragino Sans GB", -apple-system, "Helvetica Neue", sans-serif; font-size: 10.5pt; line-height: 1.7; color: #1d1b26; }
h1 { font-size: 20pt; line-height: 1.3; margin: 0 0 12pt; padding-bottom: 8pt; border-bottom: 2px solid #8771f6; }
h2 { font-size: 14.5pt; margin: 20pt 0 8pt; color: #3b2f8a; break-after: avoid; }
h3 { font-size: 12pt; margin: 14pt 0 6pt; break-after: avoid; }
h4 { font-size: 11pt; margin: 12pt 0 4pt; }
p, li { orphans: 3; widows: 3; }
a { color: #4a5fd1; text-decoration: none; word-break: break-all; }
code { font-family: "SF Mono", Menlo, monospace; font-size: 9pt; background: #f2f0fa; padding: 1px 4px; border-radius: 3px; }
pre { background: #f6f5fb; border: 1px solid #e3e0f2; border-radius: 6px; padding: 8pt 10pt; overflow-wrap: anywhere; white-space: pre-wrap; break-inside: avoid; }
pre code { background: none; padding: 0; }
blockquote { margin: 8pt 0; padding: 4pt 12pt; border-left: 3px solid #8771f6; background: #f7f6fd; color: #4a4560; }
table { border-collapse: collapse; width: 100%; margin: 8pt 0; font-size: 9pt; break-inside: auto; }
th, td { border: 1px solid #dcd8ee; padding: 4pt 6pt; vertical-align: top; overflow-wrap: anywhere; }
th { background: #efecfb; text-align: left; }
tr { break-inside: avoid; }
hr { border: none; border-top: 1px solid #dcd8ee; margin: 16pt 0; }
strong { color: #111; }
`;
const csp = `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">`;
fs.writeFileSync(out, `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">${csp}<title>${title}</title><style>${css}</style></head><body>${marked.parse(md)}</body></html>`);
