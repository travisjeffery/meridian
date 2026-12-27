// Apply a saved theme override before first paint. Default ("system") follows
// prefers-color-scheme via CSS color-scheme: light dark.
(function () {
  try {
    var t = localStorage.getItem('meridian-theme');
    if (t === 'light' || t === 'dark') {
      document.documentElement.setAttribute('data-theme', t);
    }
  } catch (e) {}
})();
