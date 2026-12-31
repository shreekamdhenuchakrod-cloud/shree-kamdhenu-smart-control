'use strict';

const fs = require('fs');
const path = require('path');

const root = path.resolve(__dirname, '..');
const out = path.join(root, 'www');

const FILES = [
  'index.html',
  'styles.css',
  'i18n.js',
  'app.js',
  'manifest.json',
  'sw.js',
];

fs.rmSync(out, { recursive: true, force: true });
fs.mkdirSync(out, { recursive: true });

for (const f of FILES) {
  fs.copyFileSync(path.join(root, f), path.join(out, f));
}

fs.cpSync(path.join(root, 'icons'), path.join(out, 'icons'), { recursive: true });

console.log('Prepared www/ with', FILES.length, 'core files + icons/');
