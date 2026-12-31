/* Shree Kamdhenu Smart Control — Versioned Service Worker */
'use strict';

var APP_VERSION = '1.4.1';
var CACHE_VERSION = 'kamdhenu-v' + APP_VERSION;

var APP_SHELL_FILES = [
  './',
  './index.html',
  './styles.css',
  './i18n.js',
  './app.js',
  './manifest.json',
];

var STATIC_ASSETS = [
  './icons/favicon.svg',
  './icons/icon-192.png',
  './icons/icon-512.png',
  './icons/icon-maskable-512.png',
  './icons/apple-touch-icon.png',
];

var PINNED_CDN = [
  'https://cdn.jsdelivr.net/npm/mqtt@5.10.3/dist/mqtt.min.js',
  'https://cdn.jsdelivr.net/npm/qrcode-generator@1.4.4/qrcode.min.js',
];

self.addEventListener('install', function (event) {
  event.waitUntil(
    caches.open(CACHE_VERSION).then(function (cache) {
      return cache.addAll(APP_SHELL_FILES.concat(STATIC_ASSETS)).then(function () {
        return Promise.all(
          PINNED_CDN.map(function (url) {
            return cache.add(url).catch(function () {
              return null;
            });
          })
        );
      });
    })
  );
  // On first install (no existing controller), activate immediately;
  // on updates, wait cleanly so the app can show "Update Now" without interrupting a live switch.
  if (!self.registration.active) {
    self.skipWaiting();
  }
});

self.addEventListener('activate', function (event) {
  event.waitUntil(
    caches.keys().then(function (keys) {
      return Promise.all(
        keys
          .filter(function (k) {
            return k !== CACHE_VERSION;
          })
          .map(function (k) {
            return caches.delete(k);
          })
      );
    }).then(function () {
      return self.clients.claim();
    })
  );
});

self.addEventListener('message', function (event) {
  if (event.data && event.data.type === 'SKIP_WAITING') {
    self.skipWaiting();
  } else if (event.data && event.data.type === 'GET_VERSION' && event.ports && event.ports[0]) {
    event.ports[0].postMessage({ version: APP_VERSION });
  }
});

self.addEventListener('fetch', function (event) {
  var req = event.request;
  if (req.method !== 'GET') return;

  var url = new URL(req.url);
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return;

  var isSameOrigin = url.origin === self.location.origin;
  var isHtmlNav = req.mode === 'navigate' || req.destination === 'document';
  var isAppCode =
    isSameOrigin &&
    (url.pathname.endsWith('.js') ||
      url.pathname.endsWith('.css') ||
      url.pathname.endsWith('.json') ||
      url.pathname.endsWith('.html'));

  // Network-first for HTML & app code so version updates always reach phones cleanly
  if (isHtmlNav || isAppCode) {
    event.respondWith(
      fetch(req, { cache: 'no-cache' })
        .then(function (res) {
          if (res && res.ok) {
            var copy = res.clone();
            caches.open(CACHE_VERSION).then(function (cache) {
              cache.put(isHtmlNav ? './index.html' : req, copy);
            });
          }
          return res;
        })
        .catch(function () {
          return caches.match(isHtmlNav ? './index.html' : req);
        })
    );
    return;
  }

  // Cache-first for immutable icons and pinned mqtt.js CDN asset
  if (isSameOrigin || PINNED_CDN.indexOf(req.url) !== -1) {
    event.respondWith(
      caches.match(req).then(function (cached) {
        if (cached) return cached;
        return fetch(req).then(function (res) {
          if (res && res.ok) {
            var copy = res.clone();
            caches.open(CACHE_VERSION).then(function (cache) {
              cache.put(req, copy);
            });
          }
          return res;
        });
      })
    );
  }
});
