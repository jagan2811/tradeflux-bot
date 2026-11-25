// Builds the served copy of the dashboard (run by docker/Dockerfile.api):
//
//   node build_dashboard.mjs <react-dashboard-light.html> <out dir> <compiled tailwind.css>
//
// The source page compiles its ~1 MB of JSX in the browser with Babel on
// every load (several seconds before anything shows). This compiles it once
// here with esbuild into dist/dashboard.<hash>.js, drops Babel from the page
// and swaps React's development builds for the production ones. The compiled
// Tailwind file goes along as dist/tailwind.<hash>.css. The source
// file is untouched, so opening it from disk keeps working as before.
import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { transformSync } from 'esbuild';

const [source, outDir, cssFile] = process.argv.slice(2);
if (!source || !outDir || !cssFile) {
    console.error('usage: node build_dashboard.mjs <page.html> <out dir> <tailwind.css>');
    process.exit(2);
}

let html = readFileSync(source, 'utf8');

// Each step must find what it replaces: a page that changed shape fails the
// build instead of quietly shipping a half-converted dashboard.
function replaceOnce(pattern, replacement, what) {
    const matches = html.match(new RegExp(pattern.source, pattern.flags.includes('g') ? pattern.flags : pattern.flags + 'g'));
    if (!matches || matches.length !== 1) {
        throw new Error(`build_dashboard: expected exactly one ${what}, found ${matches ? matches.length : 0}`);
    }
    html = html.replace(pattern, () => replacement);
}

const app = html.match(/<script type="text\/babel">([\s\S]*?)<\/script>/);
if (!app) throw new Error('build_dashboard: no <script type="text/babel"> block found');

const { code } = transformSync(app[1], {
    loader: 'jsx',
    jsx: 'transform',          // React.createElement / React.Fragment, as Babel's react preset
    target: 'es2020',
    minify: true,
    charset: 'utf8',
});
const name = `dashboard.${createHash('sha256').update(code).digest('hex').slice(0, 10)}.js`;

replaceOnce(/<script type="text\/babel">[\s\S]*?<\/script>/, `<script src="dist/${name}"></script>`, 'app script');
replaceOnce(/\s*<script[^>]*src="https:\/\/unpkg\.com\/@babel\/standalone\/babel\.min\.js"[^>]*><\/script>/, '', 'Babel script');
replaceOnce(/react@18\/umd\/react\.development\.js/, 'react@18/umd/react.production.min.js', 'React script');
replaceOnce(/react-dom@18\/umd\/react-dom\.development\.js/, 'react-dom@18/umd/react-dom.production.min.js', 'ReactDOM script');

const css = readFileSync(cssFile, 'utf8');
if (css.length < 20000) throw new Error(`build_dashboard: ${cssFile} looks incomplete (${css.length} bytes)`);
const cssName = `tailwind.${createHash('sha256').update(css).digest('hex').slice(0, 10)}.css`;
replaceOnce(/href="assets\/tailwind\.css"/, `href="dist/${cssName}"`, 'Tailwind stylesheet');

mkdirSync(outDir, { recursive: true });
writeFileSync(join(outDir, cssName), css);
writeFileSync(join(outDir, name), code);
writeFileSync(join(outDir, 'index.html'), html);
console.log(`dashboard built: ${name} (${Math.round(code.length / 1024)} KB), index.html (${Math.round(html.length / 1024)} KB)`);
