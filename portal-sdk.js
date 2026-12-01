/* portal-sdk.js: GameMonetize + Famobi + Addicting Games in one file. Picks the portal at runtime and loads only that portal's SDK. */
/* Shared by every build. window.Portal is the ONLY thing the game talks to. */
window.Portal = { name: 'none', gameplay: function (on) {}, happy: function () {}, matchEnd: function () {} };
window.PortalAdapters = window.PortalAdapters || {};
/* min ms between interstitials so a short match never gets an ad every time */
window.__adGap = 90e3; window.__adLast = Date.now();
window.__adOk = function () { var n = Date.now(); if (n - window.__adLast < window.__adGap) return false; window.__adLast = n; return true; };
/* Turn one adapter on: it becomes window.Portal and loads ONLY its own SDK. */
window.PortalUse = function (name) {
  var a = window.PortalAdapters[name]; if (!a) return;
  window.Portal = a;
  try { a.init && a.init(); } catch (e) {}
};
/* Work out which portal is hosting us. ?portal=name overrides (for testing). */
window.PortalDetect = function () {
  var hints = [];
  try { var q = new URLSearchParams(location.search).get('portal'); if (q) return q; } catch (e) {}
  try { hints.push(String(document.referrer || '')); } catch (e) {}
  try { var ao = location.ancestorOrigins; for (var i = 0; ao && i < ao.length; i++) hints.push(ao[i]); } catch (e) {}
  try { hints.push(location.hostname); } catch (e) {}
  var s = hints.join(' ').toLowerCase();
  if (/gamemonetize\./.test(s)) return 'gamemonetize';
  if (/famobi\./.test(s)) return 'famobi';
  if (/addictinggames\./.test(s)) return 'addictinggames';
  return '';
};

/* GameMonetize. Replace YOUR_GAME_ID with the id from your GameMonetize dashboard
   (Game Management > My games). If their snippet differs from this, use theirs. */
window.PortalAdapters.gamemonetize = {
  name: 'gamemonetize',
  init: function () {
    window.SDK_OPTIONS = {
      gameId: 'YOUR_GAME_ID',
      onEvent: function (a) {
        switch (a.name) {
          case 'SDK_GAME_PAUSE': window.adMute = true; break;   // ad starting: the game already uses window.adMute to silence audio
          case 'SDK_GAME_START': window.adMute = false; break;  // ad finished
          case 'SDK_READY': break;
        }
      }
    };
    (function (a, b, c) {
      var d = a.getElementsByTagName(b)[0];
      if (a.getElementById(c)) return;
      a = a.createElement(b); a.id = c; a.src = 'https://api.gamemonetize.com/sdk.js';
      d.parentNode.insertBefore(a, d);
    })(document, 'script', 'gamemonetize-sdk');
  },
  gameplay: function (on) {},
  happy: function () {},
  matchEnd: function () {
    if (!window.__adOk()) return;
    setTimeout(function () {                       // let the final whistle land first
      try { if (window.sdk && typeof sdk.showBanner === 'function') sdk.showBanner(); } catch (e) {}
    }, 1200);
  }
};

/* Famobi. Famobi runs its own ads, so the game only reports what the player is doing.
   Method names match several public Famobi integration projects tested on Famobi's local tester.
   Famobi's official docs weren't reachable, so check against them after they accept your game.
   NOT done: sendScore/sendProgress, and answering Famobi's own pause/mute/restart commands. */
window.PortalAdapters.famobi = {
  name: 'famobi',
  _started: false, _paused: false,
  init: function () {
    var s = document.createElement('script');
    s.src = 'https://api.games.famobi.com/init.js';
    s.onload = function () {
      var GI = window.GameInterface; if (!GI) return;
      try { GI.init && GI.init(); } catch (e) {}
      try { GI.gameReady && GI.gameReady(); } catch (e) {}
    };
    document.head.appendChild(s);
  },
  _call: function (fn) { try { var GI = window.GameInterface; return GI && GI[fn] && GI[fn](); } catch (e) {} },
  gameplay: function (on) {
    if (on) {
      if (!this._started) { this._started = true; this._paused = false; this._call('gameStart'); }
      else if (this._paused) { this._paused = false; this._call('gameResume'); }
    } else if (this._started && !this._paused) { this._paused = true; this._call('gamePause'); }
  },
  happy: function () {},
  matchEnd: function () {
    if (!this._started) return;
    this._started = false; this._paused = false; this._call('gameEnd');
  }
};

/* Addicting Games. No public ad SDK found; games are submitted by support ticket and reviewed by hand.
   Intentionally no ads and no third-party scripts. Fill in if they send you an SDK. */
window.PortalAdapters.addictinggames = { name: 'addictinggames', init: function () {}, gameplay: function (on) {}, happy: function () {}, matchEnd: function () {} };

PortalUse(PortalDetect());
