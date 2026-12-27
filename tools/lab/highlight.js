/* Shared by the lab page and the /code full-file page. */
// Syntax highlighting: highlight.js colours the whole snippet (so multi-line strings and comments
// are understood), then we cut its HTML into lines, closing and reopening any <span> that crosses
// a line break, so each line can get its own line number.
const langOf = f => ({py: 'python', go: 'go', yaml: 'yaml', yml: 'yaml', json: 'json', toml: 'ini', md: 'markdown'})[f.split('.').pop()]
  || (f.endsWith('Dockerfile') ? 'dockerfile' : f.endsWith('justfile') ? 'bash' : null);
function hlLines(text, file) {
  const lang = langOf(file), esc = t => t.replace(/[&<>]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;'}[c]));
  let html;
  try { html = window.hljs && lang && hljs.getLanguage(lang) ? hljs.highlight(text, {language: lang, ignoreIllegals: true}).value : esc(text); }
  catch { html = esc(text); }
  const out = [], open = []; let cur = '', m; const re = /(<span[^>]*>)|(<\/span>)|([^<]+)/g;
  while ((m = re.exec(html))) {
    if (m[1]) { open.push(m[1]); cur += m[1]; }
    else if (m[2]) { open.pop(); cur += m[2]; }
    else m[3].split('\n').forEach((part, i) => { if (i) { out.push(cur + '</span>'.repeat(open.length)); cur = open.join(''); } cur += part; });
  }
  out.push(cur);
  return out;
}
