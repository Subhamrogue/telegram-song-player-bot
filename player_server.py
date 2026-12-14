"""Embedded aiohttp Telegram Mini App player UI (PulseWave) and audio streaming server."""

from __future__ import annotations

import logging
from typing import Awaitable, Callable

from aiohttp import web

from music_service import ChatQueue, TrackRegistry

logger = logging.getLogger(__name__)

PLAYER_HTML = """<!DOCTYPE html><html lang="en"><head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
  <title>PulseWave — Telegram Mini App Music Player</title>
  <script src="https://telegram.org/js/telegram-web-app.js"></script>
  <script src="https://cdn.tailwindcss.com?plugins=forms,container-queries"></script>
  <script id="tailwind-config">
globalThis.tailwind = globalThis.tailwind || {};
globalThis.tailwind.config = {
  darkMode: 'class',
  theme: {
    extend: {
      colors: {
        'primary': '#4CD7F6',
        'on-primary': '#003640',
        'primary-container': '#06B6D4',
        'on-primary-container': '#00424F',
        'secondary': '#D0BCFF',
        'on-secondary': '#3C0091',
        'secondary-container': '#571BC1',
        'on-secondary-container': '#E9DDFF',
        'accent-violet': '#8B5CF6',
        'on-accent-violet': '#0F0F0F',
        'error': '#FFB4AB',
        'on-error': '#690005',
        'background': '#0D1322',
        'on-background': '#DDE2F8',
        'surface': '#0D1322',
        'surface-container-lowest': '#080E1D',
        'surface-container-low': '#151B2B',
        'surface-container': '#191F2F',
        'surface-container-high': '#242A3A',
        'surface-container-highest': '#2F3445',
        'on-surface': '#DDE2F8',
        'on-surface-variant': '#BCC9CD',
        'outline': '#869397',
        'outline-variant': '#3D494C',
      },
      borderRadius: {
        'sm': '6px',
        'DEFAULT': '12px',
        'md': '12px',
        'lg': '16px',
        'xl': '24px',
        'full': '9999px',
      },
      spacing: {
        'xs': '4px',
        'sm': '8px',
        'md': '12px',
        'lg': '16px',
        'xl': '24px',
        '2xl': '32px',
      },
      fontFamily: {
        'headline': ['"Mulish"', 'sans-serif'],
        'title': ['"Instrument Sans"', 'sans-serif'],
        'body': ['"Instrument Sans"', 'sans-serif'],
        'label': ['"Instrument Sans"', 'sans-serif'],
        'mono': ['"Source Code Pro"', 'monospace'],
      },
      fontSize: {
        'headline-md': ['24px', { lineHeight: '30px', letterSpacing: '-0.3px', fontWeight: '700' }],
        'headline-sm': ['18px', { lineHeight: '24px', letterSpacing: '-0.2px', fontWeight: '700' }],
        'title-md': ['16px', { lineHeight: '22px', letterSpacing: '0px', fontWeight: '600' }],
        'body-md': ['14px', { lineHeight: '20px', letterSpacing: '0px', fontWeight: '400' }],
        'body-sm': ['12px', { lineHeight: '16px', letterSpacing: '0.1px', fontWeight: '400' }],
        'label-lg': ['14px', { lineHeight: '20px', letterSpacing: '0.1px', fontWeight: '600' }],
        'label-sm': ['12px', { lineHeight: '16px', letterSpacing: '0.2px', fontWeight: '500' }],
        'mono-sm': ['12px', { lineHeight: '16px', letterSpacing: '0px', fontWeight: '500' }],
      },
      transitionDuration: {
        'state-change': '120ms',
        'surface-enter': '240ms',
      },
      transitionTimingFunction: {
        'state-change': 'ease-out',
        'surface-enter': 'cubic-bezier(0.2, 0, 0, 1)',
      },
    },
  },
};
  </script>
  <link href="https://fonts.googleapis.com/css2?family=Instrument+Sans:wght@400;500;600;700&family=Mulish:wght@600;700;800&family=Source+Code+Pro:wght@500;600&display=swap" rel="stylesheet">
  <link href="https://fonts.googleapis.com/css2?family=Material+Symbols+Outlined:wght,FILL@100..700,0..1&display=block" rel="stylesheet">
  <style>
    .material-symbols-outlined {
      display: inline-block;
      width: 1em;
      height: 1em;
      line-height: 1 !important;
      box-sizing: content-box;
      overflow: hidden;
      white-space: nowrap;
      direction: ltr;
      vertical-align: middle;
    }
    [hidden] { display: none !important; }
    .player-ambient-glow {
      background:
        radial-gradient(circle at 22% 18%, rgba(6, 182, 212, 0.16), transparent 48%),
        radial-gradient(circle at 82% 28%, rgba(139, 92, 246, 0.18), transparent 52%);
    }
    .album-glow {
      box-shadow:
        0 18px 42px -12px rgba(6, 182, 212, 0.28),
        0 12px 32px -10px rgba(139, 92, 246, 0.28);
    }
    .play-btn-glow {
      box-shadow:
        0 0 28px rgba(6, 182, 212, 0.42),
        0 0 44px rgba(139, 92, 246, 0.30);
    }
    @keyframes eqPulse {
      0%, 100% { transform: scaleY(0.35); }
      50% { transform: scaleY(1); }
    }
    .eq-bar { transform-origin: bottom; animation: eqPulse 0.9s ease-in-out infinite; }
    .eq-bar:nth-child(2) { animation-delay: 0.2s; animation-duration: 0.75s; }
    .eq-bar:nth-child(3) { animation-delay: 0.4s; animation-duration: 1.05s; }
    .is-paused .eq-bar { animation-play-state: paused; transform: scaleY(0.35); }
    @keyframes waveBeat {
      0%, 100% { transform: scaleY(0.28); opacity: 0.72; }
      50% { transform: scaleY(1); opacity: 1; }
    }
    .wave-bar { transform-origin: bottom; animation: waveBeat 1.1s ease-in-out infinite; }
    .wave-bar:nth-child(2n) { animation-delay: 0.18s; animation-duration: 0.95s; }
    .wave-bar:nth-child(3n) { animation-delay: 0.34s; animation-duration: 1.25s; }
    .wave-bar:nth-child(5n) { animation-delay: 0.52s; animation-duration: 0.85s; }
    .is-paused .wave-bar { animation-play-state: paused; transform: scaleY(0.28); opacity: 0.55; }
    .seek-slider {
      -webkit-appearance: none;
      appearance: none;
      width: 100%;
      height: 6px;
      border-radius: 9999px;
      background: linear-gradient(
        90deg,
        #06B6D4 0%,
        #8B5CF6 var(--progress, 0%),
        rgba(61, 73, 76, 0.55) var(--progress, 0%),
        rgba(61, 73, 76, 0.55) 100%
      );
      outline: none;
      cursor: pointer;
    }
    .seek-slider::-webkit-slider-thumb {
      -webkit-appearance: none;
      appearance: none;
      width: 16px;
      height: 16px;
      border-radius: 9999px;
      background: #DDE2F8;
      border: 2px solid #4CD7F6;
      box-shadow: 0 0 12px rgba(76, 215, 246, 0.65);
      cursor: pointer;
      transition: transform 120ms ease-out;
    }
    .seek-slider::-webkit-slider-thumb:hover,
    .seek-slider:active::-webkit-slider-thumb { transform: scale(1.18); }
    .seek-slider::-moz-range-thumb {
      width: 16px;
      height: 16px;
      border-radius: 9999px;
      background: #DDE2F8;
      border: 2px solid #4CD7F6;
      box-shadow: 0 0 12px rgba(76, 215, 246, 0.65);
      cursor: pointer;
    }
    @media (prefers-reduced-motion: reduce) {
      .eq-bar, .wave-bar { animation: none !important; }
    }
  </style>
</head>
<body class="min-h-screen bg-surface-container-lowest text-on-surface font-body antialiased flex justify-center">

  <audio id="audio-player" preload="metadata" playsinline></audio>

  <main id="player-sheet" style="max-width: 430px;" class="w-full min-h-screen bg-surface player-ambient-glow border-x border-outline-variant/20 px-lg pt-md pb-2xl flex flex-col gap-lg relative is-paused">
    <div class="flex justify-center" aria-hidden="true">
      <span class="w-10 h-1 rounded-full bg-outline-variant/70"></span>
    </div>

    <header id="player-header" class="flex items-center justify-between gap-md">
      <span id="now-playing-pill" role="status" class="inline-flex items-center gap-sm px-md py-xs rounded-full bg-surface-container-high/80 backdrop-blur-md border border-outline-variant/40 text-on-surface">
        <span id="live-equalizer" class="inline-flex items-end gap-xs h-3" aria-hidden="true">
          <span class="eq-bar w-1 h-3 rounded-full bg-primary"></span>
          <span class="eq-bar w-1 h-2 rounded-full bg-secondary"></span>
          <span class="eq-bar w-1 h-3 rounded-full bg-primary"></span>
        </span>
        <span id="status-pill-text" class="font-label text-label-sm text-on-surface">Idle</span>
      </span>

      <span id="queue-count-badge" role="status" class="inline-flex items-center gap-xs px-md py-xs rounded-full bg-surface-container/80 backdrop-blur-md border border-outline-variant/40">
        <span class="font-label text-label-sm text-on-surface-variant">Queue</span>
        <span id="queue-count-value" class="font-mono text-mono-sm text-primary tabular-nums">(0)</span>
      </span>
    </header>

    <section aria-label="Album artwork" class="flex flex-col items-center">
      <article id="album-art-card" class="w-full p-sm rounded-xl bg-surface-container/70 backdrop-blur-md border border-outline-variant/40 album-glow">
        <div class="relative w-full aspect-square rounded-lg bg-surface-container-high overflow-hidden">
          <img id="album-cover-img" alt="Album artwork" class="w-full h-full object-cover">
          <div class="absolute inset-x-0 bottom-0 h-20 bg-gradient-to-t from-surface-container-lowest/90 via-surface-container-lowest/45 to-transparent flex items-end justify-center px-lg pb-md">
            <div id="waveform-bars" class="w-full h-8 flex items-end justify-between gap-xs" aria-hidden="true">
              <span class="wave-bar flex-1 h-4 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-7 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-5 rounded-full bg-secondary"></span>
              <span class="wave-bar flex-1 h-8 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-6 rounded-full bg-accent-violet"></span>
              <span class="wave-bar flex-1 h-4 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-7 rounded-full bg-secondary"></span>
              <span class="wave-bar flex-1 h-8 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-5 rounded-full bg-accent-violet"></span>
              <span class="wave-bar flex-1 h-7 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-4 rounded-full bg-secondary"></span>
              <span class="wave-bar flex-1 h-6 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-8 rounded-full bg-accent-violet"></span>
              <span class="wave-bar flex-1 h-5 rounded-full bg-primary"></span>
              <span class="wave-bar flex-1 h-7 rounded-full bg-secondary"></span>
              <span class="wave-bar flex-1 h-4 rounded-full bg-primary"></span>
            </div>
          </div>
        </div>
      </article>
    </section>

    <section id="track-metadata" class="flex flex-col items-center text-center gap-xs px-sm">
      <h1 id="track-title" class="font-headline text-headline-md text-on-surface text-balance">Loading...</h1>
      <p id="track-artist" class="font-body text-body-md text-on-surface-variant"></p>
    </section>

    <section id="progress-section" class="flex flex-col gap-sm">
      <label class="flex flex-col gap-sm w-full">
        <span class="sr-only font-label text-label-sm">Audio seek slider</span>
        <input id="seek-slider" type="range" min="0" max="100" value="0" step="1" style="--progress: 0%;" class="seek-slider" aria-label="Seek audio position">
        <div class="flex items-center justify-between">
          <span id="current-time" class="font-mono text-mono-sm text-on-surface-variant tabular-nums">00:00</span>
          <span id="total-duration" class="font-mono text-mono-sm text-on-surface-variant tabular-nums">00:00</span>
        </div>
      </label>
    </section>

    <section id="playback-controls" aria-label="Playback controls" class="flex items-center justify-center gap-2xl py-xs">
      <button id="next-track-btn" type="button" aria-label="Next track" class="inline-flex items-center justify-center w-12 h-12 rounded-full bg-surface-container-high/80 backdrop-blur-md border border-outline-variant/40 text-on-surface transition-colors duration-state-change ease-state-change hover:bg-surface-container-highest hover:text-primary active:scale-95 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary">
        <span class="material-symbols-outlined text-[24px]">skip_next</span>
      </button>

      <button id="play-pause-btn" type="button" aria-label="Play track" aria-pressed="false" class="inline-flex items-center justify-center w-16 h-16 rounded-full bg-gradient-to-br from-primary-container to-accent-violet text-surface-container-lowest play-btn-glow transition-transform duration-state-change ease-state-change hover:scale-105 active:scale-95 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary">
        <span id="play-pause-icon" class="material-symbols-outlined text-[32px]" style="font-variation-settings: 'FILL' 1;">play_arrow</span>
      </button>

      <button id="loop-toggle-btn" type="button" aria-label="Toggle loop" aria-pressed="false" class="inline-flex items-center justify-center w-12 h-12 rounded-full bg-surface-container-high/80 backdrop-blur-md border border-outline-variant/40 text-on-surface-variant transition-colors duration-state-change ease-state-change hover:bg-surface-container-highest hover:text-primary active:scale-95 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary">
        <span class="material-symbols-outlined text-[22px]">repeat</span>
      </button>
    </section>

    <section id="telegram-actions" aria-label="Telegram actions" class="grid grid-cols-[1fr_auto] gap-md items-stretch">
      <button id="send-audio-btn" type="button" class="inline-flex items-center justify-center gap-sm px-lg py-md rounded-lg bg-gradient-to-r from-primary-container to-accent-violet text-surface-container-lowest font-label text-label-lg transition-transform duration-state-change ease-state-change hover:brightness-110 active:scale-95 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary">
        <span class="material-symbols-outlined text-[20px]" aria-hidden="true">send</span>
        <span>Send Audio to Chat</span>
      </button>

      <button id="refresh-btn" type="button" aria-label="Refresh queue" class="inline-flex items-center justify-center gap-xs px-lg py-md rounded-lg bg-surface-container-high/80 backdrop-blur-md border border-outline-variant/50 text-on-surface font-label text-label-lg transition-colors duration-state-change ease-state-change hover:bg-surface-container-highest active:scale-95 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary">
        <span class="material-symbols-outlined text-[18px]" aria-hidden="true">refresh</span>
        <span>Refresh</span>
      </button>
    </section>

    <div id="action-toast" role="status" aria-live="polite" hidden class="flex items-center justify-center gap-sm px-md py-sm rounded-lg bg-surface-container-high/90 backdrop-blur-md border border-primary/40 text-on-surface">
      <span class="material-symbols-outlined text-[18px] text-primary" aria-hidden="true">check_circle</span>
      <span id="action-toast-text" class="font-label text-label-sm text-on-surface">Ready</span>
    </div>

    <section id="up-next-section" aria-label="Up Next queue" class="flex flex-col gap-md">
      <div class="flex items-center justify-between">
        <h2 class="font-headline text-headline-sm text-on-surface">Up Next</h2>
      </div>
      <div id="queue-list" class="flex flex-col gap-sm"></div>
      <div id="queue-empty-state" hidden class="flex flex-col items-center justify-center text-center gap-xs p-xl rounded-lg bg-surface-container-low/60 border border-outline-variant/30">
        <span class="material-symbols-outlined text-[28px] text-outline" aria-hidden="true">queue_music</span>
        <p class="font-title text-title-md text-on-surface">Queue is empty</p>
        <p class="font-body text-body-sm text-on-surface-variant">Send /play &lt;song&gt; in Telegram to add tracks.</p>
      </div>
    </section>
  </main>

  <script>
    (function () {
      const tg = window.Telegram && window.Telegram.WebApp;
      if (tg) {
        tg.ready();
        tg.expand();
      }

      const chatId = __CHAT_ID__;
      const FALLBACK_COVER = 'data:image/svg+xml;utf8,' + encodeURIComponent(
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 400 400">' +
        '<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">' +
        '<stop offset="0%" stop-color="#06B6D4"/><stop offset="50%" stop-color="#1E293B"/>' +
        '<stop offset="100%" stop-color="#8B5CF6"/></linearGradient></defs>' +
        '<rect width="400" height="400" fill="url(#g)"/>' +
        '<circle cx="200" cy="200" r="88" fill="none" stroke="rgba(221,226,248,0.28)" stroke-width="6"/>' +
        '<circle cx="200" cy="200" r="24" fill="rgba(76,215,246,0.85)"/></svg>'
      );

      let activeTrackId = null;
      let isLooping = false;
      let isSeeking = false;
      let toastTimeoutId = null;

      const audio = document.getElementById('audio-player');
      const playerSheet = document.getElementById('player-sheet');
      const statusPillText = document.getElementById('status-pill-text');
      const queueCountValue = document.getElementById('queue-count-value');
      const albumCoverImg = document.getElementById('album-cover-img');
      const trackTitleEl = document.getElementById('track-title');
      const trackArtistEl = document.getElementById('track-artist');
      const seekSlider = document.getElementById('seek-slider');
      const currentTimeEl = document.getElementById('current-time');
      const totalDurationEl = document.getElementById('total-duration');
      const playPauseBtn = document.getElementById('play-pause-btn');
      const playPauseIcon = document.getElementById('play-pause-icon');
      const nextTrackBtn = document.getElementById('next-track-btn');
      const loopToggleBtn = document.getElementById('loop-toggle-btn');
      const sendAudioBtn = document.getElementById('send-audio-btn');
      const refreshBtn = document.getElementById('refresh-btn');
      const queueListEl = document.getElementById('queue-list');
      const queueEmptyEl = document.getElementById('queue-empty-state');
      const actionToast = document.getElementById('action-toast');
      const actionToastText = document.getElementById('action-toast-text');

      albumCoverImg.src = FALLBACK_COVER;
      albumCoverImg.addEventListener('error', function () { albumCoverImg.src = FALLBACK_COVER; });

      function formatTime(totalSeconds) {
        if (!Number.isFinite(totalSeconds) || totalSeconds < 0) return '00:00';
        const mins = Math.floor(totalSeconds / 60);
        const secs = Math.floor(totalSeconds % 60);
        return String(mins).padStart(2, '0') + ':' + String(secs).padStart(2, '0');
      }

      function updateSlider(current, total) {
        const safeTotal = Number.isFinite(total) && total > 0 ? total : 1;
        const safeCur = Math.min(safeTotal, Math.max(0, Number.isFinite(current) ? current : 0));
        const pct = (safeCur / safeTotal) * 100;
        seekSlider.max = String(Math.floor(safeTotal));
        seekSlider.value = String(Math.floor(safeCur));
        seekSlider.style.setProperty('--progress', pct.toFixed(2) + '%');
        currentTimeEl.textContent = formatTime(safeCur);
        totalDurationEl.textContent = formatTime(total);
      }

      function setPlayingUI(playing) {
        if (playing) {
          playerSheet.classList.remove('is-paused');
          playPauseIcon.textContent = 'pause';
          playPauseBtn.setAttribute('aria-label', 'Pause track');
          playPauseBtn.setAttribute('aria-pressed', 'true');
          statusPillText.textContent = 'Now Playing';
        } else {
          playerSheet.classList.add('is-paused');
          playPauseIcon.textContent = 'play_arrow';
          playPauseBtn.setAttribute('aria-label', 'Play track');
          playPauseBtn.setAttribute('aria-pressed', 'false');
          statusPillText.textContent = activeTrackId ? 'Paused' : 'Idle';
        }
      }

      function showToast(message) {
        actionToastText.textContent = message;
        actionToast.hidden = false;
        if (toastTimeoutId) clearTimeout(toastTimeoutId);
        toastTimeoutId = setTimeout(function () { actionToast.hidden = true; }, 2600);
      }

      function triggerHaptic() {
        try {
          if (tg && tg.HapticFeedback) tg.HapticFeedback.impactOccurred('light');
        } catch (err) {}
      }

      function renderQueue(items) {
        queueCountValue.textContent = '(' + items.length + ')';
        queueListEl.innerHTML = '';
        if (items.length === 0) {
          queueListEl.hidden = true;
          queueEmptyEl.hidden = false;
          return;
        }
        queueListEl.hidden = false;
        queueEmptyEl.hidden = true;

        items.forEach(function (item, idx) {
          const card = document.createElement('div');
          card.setAttribute('role', 'button');
          card.setAttribute('tabindex', '0');
          card.className = 'queue-item flex items-center justify-between gap-md p-md rounded-lg bg-surface-container-low/80 backdrop-blur-md border border-outline-variant/30 transition-colors duration-state-change ease-state-change hover:bg-surface-container-high/80 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-primary cursor-pointer';

          const left = document.createElement('div');
          left.className = 'flex items-center gap-md min-w-0';

          const indexSpan = document.createElement('span');
          indexSpan.className = 'font-mono text-mono-sm text-primary tabular-nums w-5 text-center shrink-0';
          indexSpan.textContent = String(idx + 1).padStart(2, '0');

          const metaDiv = document.createElement('div');
          metaDiv.className = 'min-w-0';

          const titleEl = document.createElement('h3');
          titleEl.className = 'font-title text-title-md text-on-surface truncate';
          titleEl.textContent = item.title;

          const artistEl = document.createElement('p');
          artistEl.className = 'font-body text-body-sm text-on-surface-variant truncate';
          artistEl.textContent = item.artist;

          metaDiv.appendChild(titleEl);
          metaDiv.appendChild(artistEl);
          left.appendChild(indexSpan);
          left.appendChild(metaDiv);

          const durationSpan = document.createElement('span');
          durationSpan.className = 'font-mono text-mono-sm text-on-surface-variant tabular-nums shrink-0';
          durationSpan.textContent = formatTime(item.duration);

          card.appendChild(left);
          card.appendChild(durationSpan);

          card.addEventListener('click', function () { jumpToIndex(idx); });
          card.addEventListener('keydown', function (e) {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault();
              jumpToIndex(idx);
            }
          });
          queueListEl.appendChild(card);
        });
      }

      async function loadState() {
        const res = await fetch('/api/state/' + chatId);
        const data = await res.json();
        const np = data.now_playing;

        if (!np) {
          activeTrackId = null;
          trackTitleEl.textContent = 'Nothing playing right now';
          trackArtistEl.textContent = 'Send /play <song> in Telegram';
          albumCoverImg.src = FALLBACK_COVER;
          audio.removeAttribute('src');
          audio.load();
          updateSlider(0, 0);
          setPlayingUI(false);
        } else {
          trackTitleEl.textContent = np.title;
          trackArtistEl.textContent = np.artist;
          if (activeTrackId !== np.track_id) {
            activeTrackId = np.track_id;
            albumCoverImg.src = np.thumbnail || FALLBACK_COVER;
            updateSlider(0, np.duration || 0);
            audio.src = '/stream/' + np.track_id;
            audio.play().catch(function () { setPlayingUI(false); });
          }
        }
        renderQueue(data.upcoming || []);
      }

      async function advanceTrack() {
        await fetch('/api/next/' + chatId, { method: 'POST' });
        await loadState();
      }

      async function jumpToIndex(idx) {
        triggerHaptic();
        await fetch('/api/jump/' + chatId + '/' + idx, { method: 'POST' });
        await loadState();
      }

      playPauseBtn.addEventListener('click', function () {
        triggerHaptic();
        if (!activeTrackId) return;
        if (audio.paused) {
          audio.play().catch(function () {});
        } else {
          audio.pause();
        }
      });

      nextTrackBtn.addEventListener('click', function () {
        triggerHaptic();
        advanceTrack();
      });

      loopToggleBtn.addEventListener('click', function () {
        isLooping = !isLooping;
        audio.loop = isLooping;
        loopToggleBtn.setAttribute('aria-pressed', String(isLooping));
        if (isLooping) {
          loopToggleBtn.classList.remove('text-on-surface-variant', 'border-outline-variant/40');
          loopToggleBtn.classList.add('text-primary', 'border-primary/60');
        } else {
          loopToggleBtn.classList.add('text-on-surface-variant', 'border-outline-variant/40');
          loopToggleBtn.classList.remove('text-primary', 'border-primary/60');
        }
        triggerHaptic();
      });

      seekSlider.addEventListener('input', function () {
        isSeeking = true;
        const val = Number(seekSlider.value) || 0;
        const total = Number.isFinite(audio.duration) ? audio.duration : Number(seekSlider.max) || 0;
        updateSlider(val, total);
      });

      seekSlider.addEventListener('change', function () {
        const val = Number(seekSlider.value) || 0;
        if (Number.isFinite(audio.duration)) audio.currentTime = val;
        isSeeking = false;
      });

      sendAudioBtn.addEventListener('click', async function () {
        triggerHaptic();
        if (!activeTrackId) {
          showToast('No track loaded yet');
          return;
        }
        showToast('Sending audio to Telegram chat...');
        const res = await fetch('/api/send/' + chatId + '/' + activeTrackId, { method: 'POST' });
        showToast(res.ok ? 'Audio sent to Telegram chat' : 'Could not send audio');
      });

      refreshBtn.addEventListener('click', async function () {
        triggerHaptic();
        await loadState();
        showToast('Queue refreshed');
      });

      audio.addEventListener('play', function () { setPlayingUI(true); });
      audio.addEventListener('pause', function () { setPlayingUI(false); });
      audio.addEventListener('loadedmetadata', function () {
        updateSlider(audio.currentTime, audio.duration);
      });
      audio.addEventListener('timeupdate', function () {
        if (!isSeeking) {
          const total = Number.isFinite(audio.duration) ? audio.duration : Number(seekSlider.max) || 0;
          updateSlider(audio.currentTime, total);
        }
      });
      audio.addEventListener('ended', function () {
        if (!isLooping) advanceTrack();
      });

      loadState();
      setInterval(loadState, 5000);
    })();
  </script>
</body></html>
"""


def create_player_app(
    get_queue: Callable[[int], ChatQueue],
    registry: TrackRegistry,
    send_audio_cb: Callable[[int, str], Awaitable[None]] | None = None,
) -> web.Application:
    """Create the aiohttp web app serving the PulseWave Telegram Mini App and audio stream."""
    app = web.Application()

    async def handle_health(request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def handle_player_page(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        html = PLAYER_HTML.replace("__CHAT_ID__", raw_id)
        return web.Response(text=html, content_type="text/html")

    async def handle_state(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        q = get_queue(int(raw_id))
        return web.json_response(
            {
                "now_playing": q.now_playing.to_dict() if q.now_playing else None,
                "upcoming": [t.to_dict() for t in q.upcoming],
            }
        )

    async def handle_next(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        q = get_queue(int(raw_id))
        nxt = q.advance()
        return web.json_response({"now_playing": nxt.to_dict() if nxt else None})

    async def handle_jump(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        raw_idx = request.match_info["index"]
        if not raw_id.lstrip("-").isdigit() or not raw_idx.isdigit():
            raise web.HTTPBadRequest(text="Invalid parameters")
        q = get_queue(int(raw_id))
        chosen = q.jump_to(int(raw_idx))
        if not chosen:
            raise web.HTTPNotFound(text="Queue index out of range")
        return web.json_response({"now_playing": chosen.to_dict()})

    async def handle_send(request: web.Request) -> web.Response:
        raw_id = request.match_info["chat_id"]
        track_id = request.match_info["track_id"]
        if not raw_id.lstrip("-").isdigit():
            raise web.HTTPBadRequest(text="Invalid chat_id")
        if not send_audio_cb:
            raise web.HTTPServiceUnavailable(text="Audio sender unavailable")
        await send_audio_cb(int(raw_id), track_id)
        return web.json_response({"ok": True})

    async def handle_stream(request: web.Request) -> web.StreamResponse:
        track_id = request.match_info["track_id"]
        try:
            filepath, _ = await registry.ensure_downloaded(track_id)
        except ValueError as exc:
            raise web.HTTPNotFound(text=str(exc)) from exc
        except Exception as exc:
            logger.warning("Stream download failed for %s: %s", track_id, exc)
            raise web.HTTPInternalServerError(text=str(exc)) from exc
        return web.FileResponse(path=filepath)

    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/player/{chat_id}", handle_player_page)
    app.router.add_get("/api/state/{chat_id}", handle_state)
    app.router.add_post("/api/next/{chat_id}", handle_next)
    app.router.add_post("/api/jump/{chat_id}/{index}", handle_jump)
    app.router.add_post("/api/send/{chat_id}/{track_id}", handle_send)
    app.router.add_get("/stream/{track_id}", handle_stream)
    return app
