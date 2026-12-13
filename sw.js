// Minimal service worker so the site can be installed as an app.
// Chat needs a live connection, so nothing is cached: requests go straight to the network.
self.addEventListener("install", () => self.skipWaiting());
self.addEventListener("activate", (e) => e.waitUntil(self.clients.claim()));
self.addEventListener("fetch", () => {});
