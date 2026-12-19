"""Build a minimal SVG sprite containing only the icons this app actually uses.

The upstream Bootstrap Icons sprite is ~1MB / 2000+ symbols. Extracting just the
icons referenced by the templates and JS keeps the payload small while staying
fully offline. Icon names are collected from the source rather than hand-listed,
so adding an icon to a template and re-running this picks it up.

The sprite is served as an external, versioned static asset
(static/vendor/icons.svg?v=...), so pages cache it for a year instead of
inlining ~29KB of <symbol> definitions into every response.
"""
import glob
import io
import re
import xml.etree.ElementTree as ET

SRC = '/tmp/bi-src/sprite.svg'
OUT = 'src/main/resources/static/vendor/icons.svg'
SVG_NS = 'http://www.w3.org/2000/svg'

# Collect every icon name used in templates and JS.
used = set()
for path in glob.glob('src/main/resources/templates/**/*.html', recursive=True):
    s = io.open(path, encoding='utf-8').read()
    # Templates reference the external sprite:
    #   <use th:href="@{/vendor/icons.svg(v=${assetVersion})} + '#name'"/>
    # or a conditional expression with several '#name' literals.
    for tag in re.findall(r'<use\b[^>]*>', s):
        for m in re.finditer(r"(?:href=\"[^\"]*#([a-z0-9-]+)\"|'#([a-z0-9-]+)')", tag):
            used.add(m.group(1) or m.group(2))
for path in glob.glob('src/main/resources/static/js/*.js'):
    s = io.open(path, encoding='utf-8').read()
    used.update(re.findall(r"icon\('([a-z0-9-]+)'\)", s))
    used.update(re.findall(r"iconHtml\('([a-z0-9-]+)'\)", s))
    used.update(re.findall(r"icon(?:Href|Ref)\('([a-z0-9-]+)'\)", s))
    # Conditional call arguments, e.g. icon(ok ? 'check-circle-fill' : 'x-circle-fill').
    for args in re.findall(r"\b(?:icon|iconHtml|iconHref|iconRef)\s*\(([^;]*?)\)", s, re.S):
        used.update(re.findall(r"'([a-z0-9][a-z0-9-]*)'", args))
    used.update(re.findall(r"'#([a-z0-9-]+)'", s))
    # ICONS map values, e.g. ok: 'check-circle-fill'
    used.update(re.findall(r"^\s*\w+: '([a-z0-9-]+)',?$", s, re.M))

# Icons the JS builds at runtime; they never appear as a literal class in markup.
used.update({
    'sun-fill', 'moon-stars-fill', 'check-circle-fill', 'x-circle-fill',
    'exclamation-triangle-fill', 'info-circle-fill', 'x-lg', 'list',
})

print(f'icons referenced: {len(used)}')

ET.register_namespace('', SVG_NS)
tree = ET.parse(SRC)
root = tree.getroot()

available = {}
for sym in root.findall(f'{{{SVG_NS}}}symbol'):
    sid = sym.get('id')
    if sid:
        available[sid] = sym

missing = sorted(n for n in used if n not in available)
if missing:
    print('WARNING: not found upstream:', missing)

out = ET.Element(f'{{{SVG_NS}}}svg')
out.set('aria-hidden', 'true')

for name in sorted(used):
    sym = available.get(name)
    if sym is None:
        continue
    # Strip the upstream class attribute; styling comes from the .ico rule instead.
    if 'class' in sym.attrib:
        del sym.attrib['class']
    out.append(sym)

ET.ElementTree(out).write(OUT, encoding='utf-8', xml_declaration=False)

body = io.open(OUT, encoding='utf-8').read()
print(f'wrote {OUT}: {len(out)} symbols, {len(body) / 1024:.1f} KB')
